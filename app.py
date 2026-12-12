import sys, os, re, json, math, html, time, sqlite3, requests, ccxt, threading, base64, queue

def _eint(name, default):
    """Number settings from Render: a blank or wrong value falls back to the default instead of crashing the bot at start."""
    try: return int(float(str(os.getenv(name, default)).strip() or default))
    except Exception: return int(float(default))
def _efloat(name, default):
    try: return float(str(os.getenv(name, default)).strip() or default)
    except Exception: return float(default)
from concurrent.futures import ThreadPoolExecutor
from flask import Flask
try: from flask import request as _flask_request
except Exception: _flask_request = None

# ---------------- CONFIGURATION ----------------
API_KEY = os.getenv("BITGET_API_KEY")
API_SECRET = os.getenv("BITGET_API_SECRET")
API_PASSPHRASE = os.getenv("BITGET_API_PASSPHRASE")
TG_TOKEN = os.getenv("TG_TOKEN")
TG_CHAT_ID = str(os.getenv("TG_CHAT_ID", "")).strip()
TG_USER_ID = str(os.getenv("TG_USER_ID", "")).strip()  # optional owner-only sender lock; required when TG_CHAT_ID is a group
GROQ_KEY = os.getenv("GROQ_API_KEY")
GEMINI_KEY = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
_RENDER_DISK = os.getenv("RENDER_DISK_PATH")
if os.getenv("DB_PATH"):
    DB_PATH = os.path.abspath(os.getenv("DB_PATH"))
elif _RENDER_DISK:
    DB_PATH = os.path.abspath(os.path.join(_RENDER_DISK, "sniper.db"))
elif os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
    DB_PATH = "/var/data/sniper.db"
else:
    DB_PATH = os.path.abspath("sniper.db")
_DISK_ROOT = os.path.abspath(_RENDER_DISK) if _RENDER_DISK else None
DB_PERSISTENT = bool(DB_PATH == "/var/data" or DB_PATH.startswith("/var/data/") or
                      (_DISK_ROOT and os.path.commonpath([DB_PATH, _DISK_ROOT]) == _DISK_ROOT) or
                      os.getenv("DB_PERSISTENT") == "1")
SELL_LEFTOVERS = os.getenv("SELL_LEFTOVERS", "0") == "1"
ADOPT_UNTRACKED = os.getenv("ADOPT_UNTRACKED", "1") == "1"
EXCLUDE_COINS = {c.strip().upper() for c in os.getenv("EXCLUDE_COINS", "BGB").split(",") if c.strip()}

# Sniper Bot V83 repair notes:
# - Automatic sizing now derives quote notional from equity risk / actual stop distance (0.5% base risk).
# - Existing cash and per-trade notional caps remain in force; portfolio exposure default is 75%.
# - BTC-down momentum safety still reduces risk to MOMENTUM_RISK_PCT_BTC_DOWN (0.2%).
# - Strategy-specific stored trailing-stop percentages are now honoured.
# - ATR stop/target levels are re-anchored to the actual average fill after slippage.
# - New-token entries and manual buys use risk-based sizing; typed amounts are ceilings, not risk overrides.
# ---------------- STRATEGY ----------------
MIN_TRADE_USDT = 5.0
DEFAULT_TRADE_USDT = max(5.0, _efloat("DEFAULT_TRADE_USDT", "5"))
MIN_ORDER_USDT = 1.02
RISK_PER_TRADE_PCT = 0.5  # maximum combined risk for the whole coin holding cycle, including its one DCA
INITIAL_ENTRY_RISK_PCT = RISK_PER_TRADE_PCT / 2.0  # reserve the other half for the one permitted DCA
MAX_TRADE_PCT_OF_EQUITY = 20.0
BOT_RESERVE_ALLOCATION_PCT = 100.0  # bot may allocate up to the full USDT reserve; per-trade risk and reward/risk gates still apply
MANUAL_RESERVE_ALLOCATION_PCT = 20.0  # owner-directed manual exposure is capped at 20% of total USDT reserve
RESERVE_PROTECTED_PCT = 20.0  # permanently inaccessible share of uncommitted USDT cash; never used for buys or DCA
MAX_PORTFOLIO_EXPOSURE_PCT = max(20.0, min(90.0, _efloat("MAX_PORTFOLIO_EXPOSURE_PCT", "75")))
MAX_PORTFOLIO_DOWNSIDE_RISK_PCT = max(0.5, min(2.0, _efloat("MAX_PORTFOLIO_DOWNSIDE_RISK_PCT", "1.5")))  # keep planned stop loss below the 2% daily lock
# One DCA per position cycle; a stop-out/buyback starts a fresh cycle.
AUTO_DCA_ENABLED = True
DCA_TRIGGER_PCT = max(0.5, min(20.0, _efloat("DCA_TRIGGER_PCT", "4.0")))
DCA_MIN_STOP_PCT = max(DCA_TRIGGER_PCT + 0.5, min(30.0, _efloat("DCA_MIN_STOP_PCT", "6.0")))
MAX_OPEN_POSITIONS = _eint("MAX_OPEN_POSITIONS", 20)      # up to 20 coins at once (Setting > Max open positions changes it)
STOP_LOSS_PCT = 6.0          # DCA at -4% must precede a stop no tighter than -6%
TRAIL_PCT = 8.0
EXCHANGE_TRAIL_STEP_PCT = _efloat("EXCHANGE_TRAIL_STEP_PCT", "1.0")   # move the Bitget stop up only when the trail is at least this % above it
DAILY_LOSS_LIMIT_PCT = 2.0
HARD_STOP_ON_DAILY_LOSS = os.getenv("HARD_STOP_ON_DAILY_LOSS", "1").strip().lower() not in ("0", "false", "no", "off")   # daily loss limit hit = sell every open position
MIN_24H, MAX_24H = 1.25, 25.0
VOLUME_MONITOR_USDT = _efloat("VOLUME_MONITOR_USDT", "300000")   # enter the historical/revival watch pool
MIN_VOLUME_USDT = _efloat("MIN_VOLUME_USDT", "500000")          # standard-trade minimum; all other technical/risk gates still apply
VOLUME_STRONG_CONFIRM_USDT = _efloat("VOLUME_STRONG_CONFIRM_USDT", "1400000")  # stronger liquidity confirmation, not a hard entry requirement
RSI_MIN, RSI_MAX = 42.0, 68.0
MAX_EXTENSION_PCT = 3.5
LOOP_SECONDS = 20
SCAN_SECONDS = max(30, _eint("SCAN_SECONDS", "60"))
SCAN_WATCHDOG_SECONDS = max(180, _eint("SCAN_WATCHDOG_SECONDS", str(max(300, SCAN_SECONDS * 4))))
SCAN_RESTART_GRACE_SECONDS = max(120, _eint("SCAN_RESTART_GRACE_SECONDS", "180"))
HOURLY_BALANCE = os.getenv("HOURLY_BALANCE", "1") == "1"
BTC_RSI_MIN = 45.0
BTC_DROP_1H_PCT = 1.5
BREAKER_ERRORS, BREAKER_WINDOW = 5, 600
GATE_MAX_SPREAD_PCT = 0.3
GATE_MAX_15M_PCT = 4.0
REBUY_COOLDOWN_HOURS = 4
HANG_RESTART = os.getenv("HANG_RESTART", "1") == "1"
LEARN = os.getenv("AI_LEARN", "1") == "1"            # the buy AI writes a lesson after every losing trade and reuses it
BUY_MIN_CONF = _eint("BUY_MIN_CONF", "60")      # buy advice needs at least this confidence (0-100)
SCAN_WORKERS = min(16, max(1, _eint("SCAN_WORKERS", "8")))      # parallel scan workers (8 default, 16 max)
SCAN_RPS = max(2.0, _efloat("SCAN_RPS", "14"))                 # all workers together stay under this many Bitget requests/second
PULLBACK_MAX_CANDIDATES = max(50, _eint("PULLBACK_MAX_CANDIDATES", "400"))
STABLES = {'USDT', 'USDC', 'DAI', 'FDUSD', 'TUSD', 'USDD', 'USDE'}

# ---------------- STRATEGY SWITCHES ----------------
STRATEGY_PULLBACK = True
STRATEGY_MOMENTUM = True
REGIME_BTC_MOVE_PAUSE_PCT = _efloat("REGIME_BTC_MOVE_PAUSE_PCT", "2.5")        # BTC 24h move (either way) at/above this pauses new entries
REGIME_MEDIAN_MOVE_PAUSE_PCT = _efloat("REGIME_MEDIAN_MOVE_PAUSE_PCT", "8.0")  # median coin 24h move at/above this pauses new entries
REGIME_ROUTER_ENABLED = os.getenv("REGIME_ROUTER_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off")  # central market-aware gate for automatic entries

# ---------------- MOMENTUM STRATEGY ----------------
MOMENTUM_SCAN_SECONDS   = max(60, _eint("MOMENTUM_SCAN_SECONDS", "60"))
MOMENTUM_TOP_N          = 5
MOMENTUM_AI_POOL        = max(1, _eint("MOMENTUM_AI_POOL", "12"))
MOMENTUM_MIN_VOLUME     = 20_000_000
MOMENTUM_MIN_SCORE      = 60
MOMENTUM_MAX_FAKE_RISK  = 40
MOMENTUM_MAX_CANDIDATES = max(30, _eint("MOMENTUM_MAX_CANDIDATES", "200"))
MOMENTUM_MAX_RSI_1H     = 63.0
MOMENTUM_MAX_RSI_4H     = 65.0
MOMENTUM_MAX_24H        = 25.0
MOMENTUM_AI_GATE        = False  # AI is not an automatic-trade gate; reserved for manual buys
MOMENTUM_AUTO_BUY       = True
STRATEGY_BREAKOUT       = os.getenv("STRATEGY_BREAKOUT", "1").strip().lower() not in ("0", "false", "no", "off")   # buys a close above the 24h high on strong volume
STRATEGY_BOUNCE         = os.getenv("STRATEGY_BOUNCE", "1").strip().lower() not in ("0", "false", "no", "off")     # buys an oversold dip inside a daily uptrend
STRATEGY_VERDICT        = os.getenv("STRATEGY_VERDICT", "1").strip().lower() not in ("0", "false", "no", "off")     # auto-buys coins whose verdict is BUY
VERDICT_BLOCK           = os.getenv("VERDICT_BLOCK", "1").strip().lower() not in ("0", "false", "no", "off")        # no automatic buy of SELL / falling-knife / overbought coins
VERDICT_EXIT            = os.getenv("VERDICT_EXIT", "1").strip().lower() not in ("0", "false", "no", "off")         # automatic positions with those verdicts are sold
STRATEGY_COUNCIL        = False  # automatic strategy selection belongs to the bot, not the AIs
VERDICT_EXIT_MIN_MIN    = _eint("VERDICT_EXIT_MIN_MIN", "45")      # a new position is never verdict-sold in its first minutes
NEWSTRAT_MAX_PER_DAY    = _eint("NEWSTRAT_MAX_PER_DAY", "0")      # buys per day for each new strategy; 0 = no daily cap (max positions, cash, exposure cap and the daily loss limit still apply)
def _daycap(n): return NEWSTRAT_MAX_PER_DAY > 0 and n >= NEWSTRAT_MAX_PER_DAY
NEWSTRAT_SCAN_SECONDS   = max(60, _eint("NEWSTRAT_SCAN_SECONDS", "120"))
NEWSTRAT_CANDIDATES     = _eint("NEWSTRAT_CANDIDATES", "80")      # top coins by volume checked each round
MOMENTUM_ATR_STOP_MULT  = 2.0
MOMENTUM_ATR_TP1_MULT   = 3.0
MOMENTUM_MAX_STOP_PCT   = 8.0  # widened to keep the -4% DCA trigger safely ahead of the -6% stop
MOMENTUM_MIN_RR         = 1.2
MOMENTUM_MAX_PER_DAY    = 2
MOMENTUM_TRAIL_PCT      = 2.0
MOMENTUM_ANTI_CHASE_PRICE = 0.005
MOMENTUM_ANTI_CHASE_24H   = 1.0
MOMENTUM_RSI_DRIFT_MAX    = 5.0

# BTC behaviour for momentum
MOMENTUM_USE_BTC_FILTER           = False   # no BTC gate
MOMENTUM_USE_RELATIVE_STRENGTH    = True    # ← CHANGED: coin must beat BTC
MOMENTUM_RS_LOOKBACK_H            = 4
MOMENTUM_RS_MIN_PCT               = 2.0     # must beat BTC by this much over 4h (profile Balanced)
MOMENTUM_BTC_DOWN_SAFETY          = True    # halve risk + tighten stop when BTC down
MOMENTUM_RISK_PCT_BTC_DOWN        = 0.2
MOMENTUM_ATR_STOP_MULT_BTC_DOWN   = 1.5

def _mk_ex():
    return ccxt.bitget({'apiKey': API_KEY, 'secret': API_SECRET, 'password': API_PASSPHRASE,
                        'enableRateLimit': True, 'options': {'createMarketBuyOrderRequiresPrice': False, 'createOrder': {'createMarketBuyOrderRequiresPrice': False}}})   # newer ccxt reads it from options['createOrder']
_ENGINE_EX = _mk_ex()   # trading loop + scans (has its own rate-limit queue)
_UI_EX = _mk_ex()       # Telegram taps/commands/chat (own queue -> instant)

_SCAN_EX = _mk_ex(); _SCAN_EX.enableRateLimit = False   # scan workers: shared global limiter below instead
_SC = {"lock": threading.Lock(), "next": 0.0, "iv": 1.0 / SCAN_RPS}
def _scan_wait():
    with _SC["lock"]:
        now = time.time(); t = max(now, _SC["next"]); _SC["next"] = t + _SC["iv"]
        _SC["iv"] = max(1.0 / SCAN_RPS, _SC["iv"] * 0.98)       # slowly return to full speed after a back-off
    if t > now: time.sleep(t - now)
def _scan_backoff():
    with _SC["lock"]: _SC["iv"] = min(1.0, _SC["iv"] * 2)

class _Gated:
    def __init__(self, ex): self.ex = ex
    def __getattr__(self, name):
        a = getattr(self.ex, name)
        if not callable(a): return a
        def call(*x, **k):
            _scan_wait()
            try: return a(*x, **k)
            except Exception as e:
                if any(w in str(e).lower() for w in ("429", "rate limit", "too many")): _scan_backoff()
                raise
        return call
_SCAN_GATED = _Gated(_SCAN_EX)
_MARKET_SYNC_LOCK = threading.Lock()

def _sync_markets(ex):
    if not ex.markets:
        with _MARKET_SYNC_LOCK:
            if ex.markets: return
            try:
                if _ENGINE_EX.markets: ex.set_markets(list(_ENGINE_EX.markets.values()))
                else: ex.load_markets()
            except Exception as e: log(f"markets sync err {e}")

class _RealRouter:
    def __getattr__(self, name):
        ctx = getattr(_L, "ctx", None)
        if ctx == "scan": _sync_markets(_SCAN_EX); return getattr(_SCAN_GATED, name)
        if ctx not in ("out", "chat"): return getattr(_ENGINE_EX, name)
        _sync_markets(_UI_EX); return getattr(_UI_EX, name)
REAL = _RealRouter()
LIVE_TRADING_ENABLED = os.getenv("LIVE_TRADING_ENABLED", "0").strip().lower() in ("1", "true", "yes", "on")
LIVE_BUY_CAP_PCT = 10.0  # aggregate cap across all open bot-tracked live positions, not per coin
PAPER = {"on": not LIVE_TRADING_ENABLED}  # Live mode requires the explicit Render environment flag.
PAPER_METHODS = {"fetch_balance", "create_market_buy_order", "create_market_sell_order", "create_order", "fetch_open_orders", "cancel_order", "fetch_order", "fetch_my_trades", "fetch_closed_orders", "fetch_orders"}
class _ExRouter:
    """Every exchange call goes through here. In paper mode, account and order calls go to the simulator; market data stays real, and any other order-changing call is blocked."""
    def __getattr__(self, name):
        if PAPER["on"]:
            if name in PAPER_METHODS: return getattr(PAPER_EX, name)
            if name.startswith(("create_", "cancel_", "edit_", "withdraw", "transfer", "private")): raise RuntimeError(f"paper mode: real exchange call '{name}' blocked")
        return getattr(REAL, name)
exchange = _ExRouter()
app = Flask(__name__)
BOT_PAUSED = False
PENDING = {"action": None, "t": 0}
STATE = {"gates": [], "audit_open": {}, "hb_engine": time.time(), "hb_tg": time.time(),
         "chat": [], "btc_blocked": None, "errors": [], "rl": [], "breaker": False, "daily_equity_alert": False, "scan_running": False, "scan_started": 0, "scan_finished": 0,
         "best": None, "last_stop_check": 0, "chat_mode": False,
         "momentum": [], "momentum_last_scan": 0, "market_regime": None}
LOCK = threading.RLock()
EXEC_LOCK = threading.RLock()  # serialises all exchange orders and matching position-state updates
_UI_GEN_LOCK = threading.Lock()  # assigns a newer display generation as soon as Telegram receives a new user action
STARTED = time.time()

def _new_ui_generation():
    """Make the newest Telegram action the only action allowed to update the active command screen."""
    with _UI_GEN_LOCK:
        STATE["cancel_gen"] = int(STATE.get("cancel_gen", 0) or 0) + 1
        return STATE["cancel_gen"]

def _redact_secrets(value):
    """Mask credentials from logs, including Telegram's token-bearing request URLs."""
    out = str(value)
    for secret in (globals().get("TG_TOKEN"), globals().get("API_SECRET"), globals().get("API_KEY"), globals().get("API_PASSPHRASE"), globals().get("GH_TOKEN"), globals().get("GROQ_KEY"), globals().get("GEMINI_KEY")):
        if secret and len(str(secret)) >= 6:
            out = out.replace(str(secret), "[REDACTED]")
    out = re.sub(r"(?i)(/bot)[0-9]{5,}:[A-Za-z0-9_-]{20,}", r"\1[REDACTED]", out)
    return out

def log(*a):
    line = _redact_secrets(" ".join(str(x) for x in a)); print(line, flush=True)
    try:
        lg = STATE.setdefault("logs", []); lg.append((time.time(), line[:200])); del lg[:-80]
    except Exception: pass
def _swallow(e=None):
    """V84: replaces silent 'except: pass'. Behaviour is unchanged (the error is still ignored) but it is written to the log once per place per 10 minutes."""
    try:
        f = sys._getframe(1); key = (f.f_code.co_name, f.f_lineno)
        d = STATE.setdefault("swallow", {}); now = time.time(); rec = d.get(key) or [0, 0.0]
        rec[0] += 1
        if now - rec[1] < 600: d[key] = rec; return
        rec[1] = now; d[key] = rec
        log(f"ignored error in {key[0]}():{key[1]} ({type(e).__name__}: {str(e)[:90]}) x{rec[0]}")
    except Exception: return
_L = threading.local()
ALERT_KEEP = 24                                          # alerts remembered (browse with ◀ Older / Newer ▶)
PAGE_CHARS = _eint("PAGE_CHARS", "600")          # one output screen: at most this many characters ...
PAGE_LINES = _eint("PAGE_LINES", "10")           # ... and this many lines; longer text is paged with ◀ ▶ buttons
ALERT_PAGE_CHARS = _eint("ALERT_PAGE_CHARS", "260")
VOICE_ALERTS = os.getenv("VOICE_ALERTS", "1").strip().lower() not in ("0", "false", "no", "off")     # every alert is also spoken as a Telegram voice note
TEXT_ALERTS = os.getenv("TEXT_ALERTS", "1").strip().lower() not in ("0", "false", "no", "off")     # written alerts; with voice ON and text OFF the alert layer updates silently, in place
VOICE_LANG = (os.getenv("VOICE_LANG", "en") or "en").strip()
VOICE_KEEP_SECONDS = _eint("VOICE_KEEP_SECONDS", "10")          # a voice note is removed this many seconds after it has finished playing
ALERT_BEEP_TEXT = os.getenv("ALERT_BEEP_TEXT", "0").strip().lower() in ("1", "true", "yes", "on")   # extra short text messages for sound: OFF = alerts only go to the Inbox
VOICE_MAX_CHARS = _eint("VOICE_MAX_CHARS", "420")
SINGLE_SCREEN = True  # User requirement: exactly one active command-output message; legacy stacked output layers are disabled.
SILENT_PREFIXES = ("🛡", "🔁", "✅", "🔧", "🧹", "ℹ️")      # routine alerts update the Alerts layer in place (no buzz, nothing moves)
STARTUP_CLEAN = os.getenv("STARTUP_CLEAN", "1") == "1"
SWEEP_SPAN = 400
_IDLOCK = threading.Lock()
_LAYER_LOCK = threading.RLock()      # keeps the alert layer and the output layer in order when several threads send at once

class CtxPool(ThreadPoolExecutor):
    # worker threads inherit the caller's context so UI work stays on the UI exchange
    def submit(self, fn, *a, **k):
        ctx = getattr(_L, "ctx", None)
        def run(*aa, **kk):
            _L.ctx = ctx
            try: return fn(*aa, **kk)
            finally: _L.ctx = None
        return super().submit(run, *a, **k)

class ScanPool(ThreadPoolExecutor):
    # worker threads run in 'scan' context: own exchange instance + the global request limiter
    def submit(self, fn, *a, **k):
        def run(*aa, **kk):
            _L.ctx = "scan"
            try: return fn(*aa, **kk)
            finally: _L.ctx = None
        return super().submit(run, *a, **k)

def scan_map(fn, items):
    items = list(items)
    if not items: return []
    with ScanPool(max_workers=min(SCAN_WORKERS, len(items))) as ex: return list(ex.map(fn, items))

# ---------------- VOICE ALERTS ----------------
_VQ = queue.Queue()
def spoken(msg):
    """Alert text -> what is read aloud: no emojis, symbols or markup, money and percent as words, first VOICE_MAX_CHARS characters."""
    t = str(msg)
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"\$\s?(\d[\d,]*(?:\.\d+)?)", r"\1 dollars", t); t = re.sub(r"₦\s?(\d[\d,]*(?:\.\d+)?)", r"\1 naira", t)
    t = t.replace("−", "-"); t = re.sub(r"(?<![\w.])-\s?(?=\d)", " minus ", t)
    t = t.replace("%", " percent").replace("&", " and ").replace("@", " at ").replace("→", " to ").replace("≥", " at least ").replace("≤", " at most ")
    t = re.sub(r"([A-Z0-9]{2,10})/USDT", r"\1", t)
    t = re.sub(r"[^\w\s\.,:;!?'\-\+]", " ", t, flags=re.A)          # emojis, bars, bullets, markup
    t = re.sub(r"\s*\n\s*", ". ", t); t = re.sub(r"[ \t]+", " ", t); t = re.sub(r"(\.\s*){2,}", ". ", t).strip(" .")
    return t[:VOICE_MAX_CHARS].rsplit(" ", 1)[0] if len(t) > VOICE_MAX_CHARS else t

def tts_mp3(text):
    """Spoken audio (MP3) from Google's text-to-speech web endpoint, in pieces of at most 180 characters. Raises if it cannot be fetched."""
    parts, cur = [], ""
    for w in text.split():
        if len(cur) + len(w) + 1 > 180: parts.append(cur); cur = w
        else: cur = (cur + " " + w).strip()
    if cur: parts.append(cur)
    out = b""
    for p in parts[:6]:
        r = requests.get("https://translate.google.com/translate_tts", params={"ie": "UTF-8", "q": p, "tl": VOICE_LANG, "client": "tw-ob"}, headers={"User-Agent": "Mozilla/5.0"}, timeout=12)
        if not r.ok or len(r.content) < 200: raise RuntimeError(f"tts HTTP {r.status_code}")
        out += r.content
    return out

def send_voice_note(text):
    """Send a voice alert, then remove it after its reported playback duration plus a 45-second grace period.
    Telegram provides no playback-finished callback, so duration-based deletion is the closest supported behaviour.
    """
    mp3 = tts_mp3(text)
    r = _tg_http().post(f"https://api.telegram.org/bot{TG_TOKEN}/sendVoice", data={"chat_id": TG_CHAT_ID}, files={"voice": ("alert.mp3", mp3, "audio/mpeg")}, timeout=30)
    try: data = r.json()
    except Exception: data = {}
    if not data.get("ok"): raise RuntimeError(f"sendVoice HTTP {r.status_code}: {r.text[:120]}")
    result = data.get("result") or {}; mid = result.get("message_id")
    duration = max(1, int((result.get("voice") or {}).get("duration", 1) or 1))
    if mid:
        def _remove_played_voice():
            time.sleep(duration + max(2, VOICE_KEEP_SECONDS))
            tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid)}, quiet=True)
        threading.Thread(target=_remove_played_voice, daemon=True).start()
    return mid

def _voice_worker():
    while True:
        txt = _VQ.get()
        try: send_voice_note(txt)
        except Exception as e:
            log(f"voice alert failed, sending a short sound: {str(e)[:100]}")
            if ALERT_BEEP_TEXT: threading.Thread(target=_beep, args=("🔔", txt), daemon=True).start()      # short text that removes itself; otherwise the alert simply stays in the Inbox

def voice_enqueue(msg):
    if not (VOICE_ALERTS and TG_TOKEN and TG_CHAT_ID): return False
    if SINGLE_SCREEN and STATE.get("view", "out") != "out": return False      # AI room / Inbox open: nothing else may appear on screen
    t = spoken(msg)
    if not t: return False
    if not (STATE.get("voice_thread") and STATE["voice_thread"].is_alive()):
        STATE["voice_thread"] = threading.Thread(target=_voice_worker, daemon=True); STATE["voice_thread"].start()
    if _VQ.qsize() > 8: return False                  # a storm of alerts: keep the newest sound only
    _VQ.put(t); return True

def raw_send(msg, kb=None, mode=None, silent=False):
    if not TG_TOKEN or not TG_CHAT_ID: return None
    body = {"chat_id": TG_CHAT_ID, "text": str(msg)[:4000]}
    if silent: body["disable_notification"] = True
    if kb: body["reply_markup"] = kb
    if mode: body["parse_mode"] = mode
    r = tg_api("sendMessage", body)
    return (r.get("result") or {}).get("message_id") if r.get("ok") else None

def nav_kb(): return inline([[ ("📋 Menu", "m:main"), ("💼 Holdings", "pf:r"), ("⚙️ System", "sys:panel") ]])
def alert_kb(page=0, n=1):
    """One slim row: older / page / newer / clear. Navigation to Menu etc. lives on the Output layer, so the two layers stay short."""
    row = []
    if n > 1: row += [{"text": "◀" if page < n - 1 else "·", "callback_data": f"ap:{min(page + 1, n - 1)}"}, {"text": f"{page + 1}/{n}", "callback_data": f"ap:{page}"},
                      {"text": "▶" if page > 0 else "·", "callback_data": f"ap:{max(page - 1, 0)}"}]
    row.append({"text": "🗑 Clear", "callback_data": "al:clear"})
    pr = prop_row()
    return {"inline_keyboard": ([pr] if pr else []) + [row]}

def _repost_display():
    if SINGLE_SCREEN: return
    """Rebuild lower Telegram layers after a fresh alert: Alerts first, then Menu, then command/dashboard output."""
    # two layers only: Alerts (upper) and Output (lower). The reply keyboard is not a layer; it lives at the bottom of Telegram.
    last = STATE.get("disp_last"); old = kv_get("disp_mid")
    if not last or not old: return
    body = {"chat_id": TG_CHAT_ID, "text": last["text"][:4000], "disable_notification": True}
    if last.get("kb"): body["reply_markup"] = last["kb"]
    if last.get("mode"): body["parse_mode"] = last["mode"]
    r = tg_api("sendMessage", body, quiet=True)
    if r.get("ok"):
        kv_set("disp_mid", r["result"]["message_id"])
        tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)}, quiet=True)
        _repost_chat()

def _alert_pages(ring):
    pages, cur, n = [], [], 0                        # page 0 = newest
    for a_ in reversed(ring):
        a_ = str(a_)[:230]
        if cur and n + len(a_) + 8 > ALERT_PAGE_CHARS: pages.append(cur); cur, n = [], 0
        cur.append(a_); n += len(a_) + 8
    if cur: pages.append(cur)
    return pages or [["(no alerts)"]]

def _alert_text(ring, page=0):
    pages = _alert_pages(ring); page = min(max(int(page), 0), len(pages) - 1)
    head = "🔔 ALERTS (latest last)" + (f" · page {page + 1}/{len(pages)}" if len(pages) > 1 else "")
    try: lb = live_bal(False, 30)
    except Exception: lb = ""
    if lb: head += "\n" + lb
    return head + "\n" + "\n──────\n".join(reversed(pages[page])), page, len(pages)

def _ring_get():
    try: return json.loads(kv_get("alert_ring", "[]") or "[]")
    except Exception: return []

def _resend_alerts():
    if SINGLE_SCREEN: return
    """Re-send the alert layer as it is (no new line), e.g. below a re-created keyboard carrier."""
    ring = _ring_get(); old = kv_get("alert_mid")
    if not ring and not str(old or "").isdigit(): return
    text, page, n = _alert_text(ring or ["(no alerts)"])
    mid = raw_send(text, alert_kb(page, n))
    if mid:
        kv_set("alert_mid", mid)
        if str(old or "").isdigit(): tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)}, quiet=True)

def alert_page(page, mid):
    text, page, n = _alert_text(_ring_get(), page)
    tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(mid), "text": text, "reply_markup": alert_kb(page, n)}, quiet=True)

def _beep(lab, msg):
    mid_ = raw_send(lab + "\n" + str(msg).strip()[:120])
    if mid_: time.sleep(8); tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid_)}, quiet=True)

def alert_single(msg):
    """One-screen mode: every alert goes to the inbox and is counted on the screen. Always heard (voice that removes itself, or a short self-removing message), also while Ask AI or another command is open."""
    with _LAYER_LOCK:
        ring = (_ring_get() + [f"{time.strftime('%H:%M', time.gmtime(time.time() + 3600))} {str(msg).strip()[:450]}"])[-ALERT_KEEP:]
        kv_set("alert_ring", json.dumps(ring, ensure_ascii=False))
        if not str(msg).lstrip().startswith(SILENT_PREFIXES):
            lab = alert_label(msg); STATE["last_label"] = lab
            if STATE.get("view") == "inbox": STATE["inbox_page"] = 0
            else: STATE["unread"] = int(STATE.get("unread", 0) or 0) + 1
            if not voice_enqueue(msg) and ALERT_BEEP_TEXT: threading.Thread(target=_beep, args=(lab, msg), daemon=True).start()
        try: screen_render()
        except Exception as e: log(f"screen render: {e}")

def alert_layer(msg, kb=None):
  if SINGLE_SCREEN: return alert_single(msg)
  with _LAYER_LOCK:
    ring = (_ring_get() + [f"{time.strftime('%H:%M', time.gmtime(time.time() + 3600))} {str(msg).strip()[:450]}"])[-ALERT_KEEP:]
    kv_set("alert_ring", json.dumps(ring, ensure_ascii=False))
    if STATE.get("chat_mode"):                                   # Ask AI active: notifications are inbox-only until exit
        STATE["unread"] = int(STATE.get("unread", 0) or 0) + 1
        STATE["last_label"] = alert_label(msg)
        try: chat_layer()
        except Exception as e: log(f"inbox update: {e}")
        return
    text, page, n = _alert_text(ring, 0)
    kbd = kb if kb and "keyboard" in kb else alert_kb(page, n)
    old = kv_get("alert_mid")
    if str(msg).lstrip().startswith(SILENT_PREFIXES) and str(old or "").isdigit():
        r = tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(old), "text": text, "reply_markup": kbd}, quiet=True)
        if r.get("ok") or "not modified" in str(r.get("description", "")): return      # layer stayed exactly where it was
    spoke = voice_enqueue(msg)                                   # the alert is read aloud; the written layer then updates without a second sound
    if spoke and not TEXT_ALERTS and str(old or "").isdigit():       # voice only: the written layer is refreshed in place, no new message, no sound
        r = tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(old), "text": text, "reply_markup": kbd}, quiet=True)
        if r.get("ok") or "not modified" in str(r.get("description", "")): return
    mid = raw_send(text, kbd, silent=bool(spoke))
    if mid:
        kv_set("alert_mid", mid)
        if old:
            try: tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)})
            except Exception as _e: _swallow(_e)
        _repost_display()
        janitor()

def send_alert(msg, kb=None, mode=None, layer=None):
    ctx = getattr(_L, "ctx", None)
    if PAPER["on"] and not str(msg).startswith(("📝", "🔎 LIVE WALLET")) and (layer or "alert") != "chat" and ctx != "chat": msg = "📝 PAPER · " + str(msg)
    layer = layer or ("chat" if ctx == "chat" else "out" if ctx == "out" else "alert")
    if layer == "chat" and SINGLE_SCREEN:
        alert_layer(msg, kb)      # one-screen mode: notifications go to the Inbox, never as extra messages
    elif layer == "chat":
        track_chat(raw_send(msg, kb, mode))
        voice_enqueue(msg)  # speak alerts even while the AI room is active
    elif layer == "out":
        show(msg, None if (kb and "keyboard" in kb) else (kb or nav_kb()), mode)
        voice_enqueue(msg)  # command results/alerts are spoken while another command is running
    else: alert_layer(msg, kb)  # alert layer already queues its own voice note

def reset_display_layers():
    """Recreate the three persistent Telegram layers in the correct top-to-bottom order after a process restart."""
    STATE.update(view="out", unread=0, out_cur=None, chat_mode=False)
    for key in ("disp_mid", "alert_mid", "chat_mid"):      # the keyboard carrier is permanent: deleting it would remove the bottom keyboard
        mid = kv_get(key)
        if str(mid or "").isdigit():
            tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid)}, quiet=True)
        kv_set(key, "")
    STATE["disp_last"] = None

BOT_VERSION = "84.7"          # shown on the Coin Database screen and in the start alert, so you can see which file is running
KB_TEXT = "⌨️ Menu"
_LB = {"t": 0.0, "s": "", "busy": False}
def live_bal(block=True, max_age=20):
    """One line with the live balance: '💰 $41.29 (₦66,000) · Cash $0.00'. Cached; with block=False it never waits for the exchange (refreshes in the background)."""
    fresh = time.time() - _LB["t"] < max_age
    if fresh or (not block and _LB["s"]):
        if not fresh and not _LB["busy"]:
            _LB["busy"] = True
            def bg():
                try: live_bal(True, 0)
                finally: _LB["busy"] = False
            threading.Thread(target=bg, daemon=True).start()
        return _LB["s"]
    try:
        bal = REAL.fetch_balance(); free = float((bal.get("free") or {}).get("USDT", 0) or 0)
        total_usdt = float((bal.get("total") or {}).get("USDT", free) or 0)
        cv = sum(a * px for _, _, a, px in held_coins(bal)); tot = total_usdt + cv; r = _NGN.get("r")
        _LB["s"] = f"💰 ${tot:,.2f}" + (f" (₦{tot * r:,.0f})" if r else "") + f" · Cash ${free:,.2f}"; _LB["t"] = time.time()
    except Exception as _e: _swallow(_e)
    return _LB["s"]

def _live_inventory_poll():
    """Read-only real Bitget wallet snapshot; never submits, edits, or cancels orders."""
    bal = REAL.fetch_balance() or {}; totals = bal.get("total") or {}; now = int(time.time()); rows = []
    for coin, raw in totals.items():
        coin = str(coin).upper()
        try: amount = float(raw or 0)
        except (TypeError, ValueError): continue
        if amount <= 0 or coin in STABLES or coin in EXCLUDE_COINS or is_stock_token(coin) or re.search(r"\d+[LS]$", coin): continue
        try: price = float(_asset_usdt_price(coin))
        except Exception: price = None
        value = amount * price if price is not None and price > 0 else None
        rows.append((coin, f"{coin}/USDT", amount, price, value, now))
    c = conn(True)
    try:
        c.execute("CREATE TABLE IF NOT EXISTS live_holdings (coin TEXT PRIMARY KEY, symbol TEXT, amount REAL NOT NULL, price REAL, value_usdt REAL, checked_at INTEGER NOT NULL)")
        previous = {r["coin"]: dict(r) for r in c.execute("SELECT * FROM live_holdings")}
        seeded_row = c.execute("SELECT v FROM kv WHERE k='live_inventory_seeded'").fetchone()
        seeded = bool(seeded_row and seeded_row[0] == "1")
        current = {r[0]: r for r in rows}
        c.execute("DELETE FROM live_holdings")
        c.executemany("INSERT INTO live_holdings (coin,symbol,amount,price,value_usdt,checked_at) VALUES (?,?,?,?,?,?)", rows)
        c.execute("INSERT OR REPLACE INTO kv (k,v) VALUES ('live_inventory_seeded','1')")
        c.commit()
    finally: c.close()
    if seeded:
        changes = []
        for coin, row in current.items():
            old = previous.get(coin)
            if old is None: changes.append(f"{coin} appeared · {row[2]:.8g}")
            elif abs(float(row[2]) - float(old.get("amount") or 0)) > max(1e-10, abs(float(old.get("amount") or 0)) * 0.01): changes.append(f"{coin} quantity changed: {float(old.get('amount') or 0):.8g} → {row[2]:.8g}")
        for coin in previous:
            if coin not in current: changes.append(f"{coin} no longer in wallet")
        if changes: send_alert("🔎 LIVE WALLET CHANGE (read-only)\n" + "\n".join(changes[:12]), layer="alert")
    return len(rows)

def _live_inventory_loop():
    time.sleep(8)
    while True:
        try:
            n = _live_inventory_poll(); STATE["live_inventory_at"] = time.time(); STATE["live_inventory_count"] = n
            if not STATE.get("live_inventory_logged"):
                log(f"live wallet monitor active: {n} non-stable holdings snapshotted; read-only")
                STATE["live_inventory_logged"] = True
        except Exception as e: log(f"live wallet monitor unavailable (no order action taken): {str(e)[:140]}")
        time.sleep(60)

def carrier_text():
    try: return live_bal(False, 25) or KB_TEXT
    except Exception: return KB_TEXT
def keyboard_alive():
    """Telegram removes the bottom keyboard when the message that carries it is deleted, so that message must stay.
    True when the carrier still exists (or when Telegram could not be reached, to avoid needless re-creation)."""
    mid = kv_get("kb_mid")
    if not str(mid or "").isdigit(): return False
    r = tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(mid), "text": carrier_text()}, quiet=True)
    if not r: return True
    if r.get("ok"): return True
    d = str(r.get("description", "")).lower()
    # V82: only a really missing carrier counts as dead; rate limits / network errors must not delete and re-create the keyboard (that made the buttons flicker or stop)
    return not any(k in d for k in ("message to edit not found", "message can't be edited", "message_id_invalid", "chat not found"))

def ensure_keyboard(force=False):
    """Install the bottom keyboard (Menu + 2 shortcuts) on a permanent carrier message at the top of the chat.
    Clean-ups and Clear chat never delete it, and it is re-created whenever it is missing."""
    ver = "k8-menu-2shortcuts:" + ",".join(get_shortcuts())
    if not force and kv_get("kb_ver") == ver and keyboard_alive(): return
    old = kv_get("kb_mid"); mid = raw_send(carrier_text(), keyboard())
    if not mid: return
    kv_set("kb_ver", ver); kv_set("kb_mid", mid)
    if str(old or "").isdigit(): tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)}, quiet=True)

def restore_layers():
    """Keep the order Menu (keyboard) on top, Alerts, then Output. If the keyboard carrier is missing, re-create it
    and re-send alerts and output below it. Returns True when it had to repair something."""
    with _LAYER_LOCK:
        if keyboard_alive(): return False
        ensure_keyboard(True)
        if SINGLE_SCREEN:
            old = kv_get("disp_mid"); kv_set("disp_mid", ""); screen_render()      # V82: the old screen message is deleted, never left behind
            new = kv_get("disp_mid")
            if str(old or "").isdigit() and str(new) != str(old): tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)}, quiet=True)
        else: _resend_alerts(); _repost_display()
        return True

def note_error(kind, e=None):
    now = time.time(); msg = str(e or "")
    if "429" in msg or "rate limit" in msg.lower() or "too many" in msg.lower():
        STATE["rl"] = [x for x in STATE["rl"] if now - x < 3600] + [now]; return
    low = msg.lower()
    fatal = any(k in low for k in ("invalid api", "apikey", "api key", "signature", "passphrase", "40006", "40009", "40012", "40014", "40018", "40037", "permission denied", "ip not", "authenticat", "unauthorized"))
    transient = any(k in low for k in ("timed out", "timeout", "connection", "502", "503", "504", "network", "temporarily", "reset by peer", "max retries"))
    STATE["errors"] = [x for x in STATE["errors"] if now - x < BREAKER_WINDOW] + [now] * (BREAKER_ERRORS if fatal else 1)   # a fatal (login/key) error trips at once
    limit_n = BREAKER_ERRORS * 2 if (transient and not fatal) else BREAKER_ERRORS                                           # network hiccups need twice as many
    if len(STATE["errors"]) >= limit_n and not STATE["breaker"]:
        STATE["breaker"] = True; global BOT_PAUSED; BOT_PAUSED = True
        try: kv_set("circuit_breaker", "1"); kv_set("bot_paused", "1")
        except Exception as e: log(f"could not persist circuit breaker: {e}")
        send_alert(f"🛑 CIRCUIT BREAKER: {BREAKER_ERRORS} errors in 10 min (last: {kind}). Buying paused.", layer="alert")

_TGS = threading.local()
def _tg_http():
    """One keep-alive HTTPS session per thread: every Telegram call re-uses the open connection instead of a fresh TLS handshake."""
    s_ = getattr(_TGS, "s", None)
    if s_ is None:
        try: s_ = requests.Session(); s_.mount("https://", requests.adapters.HTTPAdapter(pool_connections=2, pool_maxsize=4, max_retries=0))
        except Exception: s_ = requests
        _TGS.s = s_
    return s_

def _sweep_strays(older_than=120):
    """Delete tracked bot messages after two minutes, including messages sent before a process restart."""
    try: tracked = json.loads(kv_get("disp_msg_expiry", "[]") or "[]")
    except Exception: tracked = []
    sent = STATE.get("sent_ts") or {}
    now = time.time()
    known = {int(m): float(t) for m, t in sent.items() if str(m).isdigit()}
    for item in tracked:
        try: known[int(item[0])] = float(item[1])
        except Exception: continue
    if not known: return 0
    keep = _layer_ids()
    if STATE.get("view") == "chat" or STATE.get("chat_mode"):
        keep |= set(_ids_get("chat_ids"))
    old = [m for m, t in known.items() if now - t >= older_than]
    stray = [m for m in old if m not in keep]
    for m in old: sent.pop(m, None)
    remaining = [[m, t] for m, t in known.items() if m not in old]
    kv_set("disp_msg_expiry", json.dumps(remaining[-10000:]))
    return _del_many(stray) if stray else 0

def _clear_expired_output():
    """Delete the command-output message after 2 minutes; keep the permanent bottom Menu keyboard."""
    try: sent_at = float(kv_get("disp_last_at", "0") or 0)
    except (TypeError, ValueError): sent_at = 0
    if not sent_at or time.time() - sent_at < 120: return False
    with _LAYER_LOCK:
        # Re-check after taking the lock: a fresh command may have replaced the output.
        try: sent_at = float(kv_get("disp_last_at", "0") or 0)
        except (TypeError, ValueError): sent_at = 0
        if not sent_at or time.time() - sent_at < 120: return False
        mid = kv_get("disp_mid")
        if str(mid or "").isdigit():
            r = tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid)}, quiet=True)
            if not (r or {}).get("ok"):
                desc = str((r or {}).get("description", "")).lower()
                if not any(x in desc for x in ("message to delete not found", "message_id_invalid")):
                    return False
        kv_set("disp_mid", "")
        STATE["disp_last"] = {"text": "", "kb": None, "mode": None}
        STATE["out_cur"] = None
        STATE["pg"] = None
        kv_set("disp_last_at", "0")
        return True

def _stray_loop():
    while True:
        time.sleep(10)
        try:
            _sweep_strays()
            _clear_expired_output()
        except Exception as e: log(f"stray sweep/output clear: {e}")

def _note_mid(m):
    try: STATE["max_mid"] = max(int(STATE.get("max_mid") or 0), int(m))
    except Exception as _e: _swallow(_e)

def _phone_safe_telegram(value):
    """Remove emoji presentation glyphs from Telegram text and button labels; keep ordinary letters, numbers and punctuation."""
    if isinstance(value, dict):
        return {k: (_phone_safe_telegram(v) if k != "callback_data" else v) for k, v in value.items()}
    if isinstance(value, list):
        return [_phone_safe_telegram(v) for v in value]
    if isinstance(value, str):
        return re.sub(r"[\U0001F1E6-\U0001F1FF\U0001F300-\U0001FAFF\u2600-\u27BF\uFE0F\u200D]", "", value)
    return value

def tg_api(method, body, quiet=False, _retry=True):
    if not TG_TOKEN: return {}
    try:
        body = _phone_safe_telegram(body)
        try: r = _tg_http().post(f"https://api.telegram.org/bot{TG_TOKEN}/{method}", json=body, timeout=10)
        except Exception:
            if _retry and method in ("editMessageText", "deleteMessage", "answerCallbackQuery"):
                time.sleep(0.4); return tg_api(method, body, quiet, False)       # V84: one quick retry so a network blip does not lose the screen update
            raise
        try: data = r.json()
        except Exception: data = {}
        if _retry and method in ("editMessageText", "deleteMessage") and (r.status_code == 429 or r.status_code >= 500):
            wait = 1.0
            try: wait = min(3.0, float((data.get("parameters") or {}).get("retry_after", 1)))
            except Exception: pass
            time.sleep(wait); return tg_api(method, body, quiet, False)
        if method == "sendMessage" and data.get("ok"):
            mid = int((data.get("result") or {}).get("message_id"))
            _note_mid(mid)
            try:
                sent_at = time.time()
                STATE.setdefault("sent_ts", {})[mid] = sent_at
                with _IDLOCK:
                    try: tracked = json.loads(kv_get("disp_msg_expiry", "[]") or "[]")
                    except Exception: tracked = []
                    tracked.append([mid, sent_at])
                    kv_set("disp_msg_expiry", json.dumps(tracked[-10000:]))
            except Exception as _e: _swallow(_e)
        if not quiet and (not r.ok or not data.get("ok")): log(f"TG {method} FAILED HTTP {r.status_code}: {data.get('description', r.text[:250])}")
        return data
    except Exception as e:
        if not quiet: log(f"TG {method} ERR: {e}")
        return {}

def prepare_telegram_polling():
    if not TG_TOKEN: return
    r = tg_api("deleteWebhook", {"drop_pending_updates": False})
    if r.get("ok"): log("Telegram webhook cleared.")

def _ids_get(key):
    try: return [int(x) for x in json.loads(kv_get(key, "[]") or "[]")]
    except Exception: return []

def track_chat(mid):
    if not mid: return
    with _IDLOCK:
        ids = _ids_get("chat_ids"); ids.append(int(mid)); kv_set("chat_ids", json.dumps(ids[-600:]))

def _layer_ids():
    return {int(x) for x in (kv_get("disp_mid"), kv_get("alert_mid"), kv_get("kb_mid"), kv_get("chat_mid")) if str(x or "").isdigit()}

def _del_many(ids):
    ids = sorted({int(i) for i in ids if i}); n = 0
    for k in range(0, len(ids), 100):
        chunk = ids[k:k + 100]
        r = tg_api("deleteMessages", {"chat_id": TG_CHAT_ID, "message_ids": chunk}, quiet=True)
        if r.get("ok"): n += len(chunk)
        else:
            for i in chunk:
                if tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": i}, quiet=True).get("ok"): n += 1
    return n

def sweep_chat(span=SWEEP_SPAN):
    # delete every recent message (yours + bot's) except the 3 layers: Menu, Alerts, Output
    top = raw_send("🧹")
    if not top: return 0
    tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(top)}, quiet=True)
    keep = _layer_ids()
    return _del_many([i for i in range(max(1, int(top) - span), int(top)) if i not in keep])

_JAN = {"t": 0, "run": False}
def janitor(delay=1.5):
    """Keep exactly three messages on screen (Menu carrier, Alerts, Output): anything else the bot or you left behind is deleted.
    Runs a moment after every screen change, so outputs can never pile up. Chat-mode (Ask AI) messages are kept until Clear chat."""
    if _JAN["run"]: return
    _JAN["run"] = True
    def go():
        try:
            time.sleep(delay)
            with _LAYER_LOCK:
                top = int(STATE.get("max_mid") or 0); kb = kv_get("kb_mid")
                if not top or not str(kb or "").isdigit(): return
                keep = _layer_ids()
                if STATE.get("view") == "chat" or STATE.get("chat_mode"):
                    keep |= set(_ids_get("chat_ids"))
                ids = [i for i in range(max(int(kb) + 1, top - 80), top + 1) if i not in keep]
                if ids: _del_many(ids)
        except Exception as e: log(f"janitor err: {e}")
        finally: _JAN["run"] = False
    threading.Thread(target=go, daemon=True).start()

def clear_chat():
    """Empty the AI room: its pages and the AIs' memory. You stay in the room."""
    n_mem = len(STATE.get("chat") or []); STATE["chat"] = []; STATE["chat_h"] = {}; STATE["chat_log"] = []; STATE["chat_page"] = 0
    with _IDLOCK:
        ids = _ids_get("chat_ids"); kv_set("chat_ids", "[]")
    _del_many([i for i in ids if i not in _layer_ids()]); sweep_chat(); restore_layers()
    if STATE.get("chat_mode"): chat_layer()

def split_pages(text, size=None, lines=None, html_mode=False):
    """Split into screens of at most `size` chars / `lines` lines. In HTML mode an open <pre> block is closed and re-opened across pages."""
    size = size or PAGE_CHARS; lines = lines or PAGE_LINES
    pages, cur, n, in_pre = [], [], 0, False
    def flush():
        nonlocal cur, n
        if cur: pages.append("\n".join(cur) + ("</pre>" if html_mode and in_pre else "")); cur, n = [], 0
    for line in str(text).split("\n"):
        while len(line) > size and not (html_mode and "<" in line):
            flush(); pages.append(line[:size]); line = line[size:]
        if cur and (n + len(line) + 1 > size or len(cur) >= lines):
            flush()
            if html_mode and in_pre: cur, n = ["<pre>"], 5
        cur.append(line); n += len(line) + 1
        if html_mode: in_pre = (in_pre or "<pre>" in line) and "</pre>" not in line
    flush()
    return pages or [""]

def pager_kb(kb, i, n):
    nav = [("◀ Prev" if i > 0 else "·", f"pg:{max(i-1, 0)}"), (f"{i+1}/{n}", f"pg:{i}"), ("Next ▶" if i < n - 1 else "·", f"pg:{min(i+1, n-1)}")]
    rows = [[{"text": t, "callback_data": d} for t, d in nav]]
    if kb and "inline_keyboard" in kb: rows += kb["inline_keyboard"]
    return _cap_keyboard({"inline_keyboard": rows}, 20)

def _decorate(text, kb):
    """Output view: badge for held alerts, plus Inbox / YES-NO buttons above the screen's own buttons."""
    un = int(STATE.get("unread", 0) or 0); pr = prop_row()
    if un: text = f"📥 {un} new · latest: {STATE.get('last_label', '🔔 Alert')}\n" + text
    if kb is None or (isinstance(kb, dict) and "inline_keyboard" in kb):
        top = ([pr] if pr else []) + ([[{"text": f"📥 Inbox ({un})", "callback_data": "ci:open"}]] if un else [])
        if top: kb = {"inline_keyboard": top + list((kb or {}).get("inline_keyboard", []))}
    return text, _cap_keyboard(kb, 20)

def inbox_view():
    text, page, n = _alert_text(_ring_get(), STATE.get("inbox_page", 0)); STATE["inbox_page"] = page
    row = []
    if n > 1: row += [{"text": "◀" if page < n - 1 else "·", "callback_data": f"ip:{min(page + 1, n - 1)}"}, {"text": f"{page + 1}/{n}", "callback_data": f"ip:{page}"}, {"text": "▶" if page > 0 else "·", "callback_data": f"ip:{max(page - 1, 0)}"}]
    pr = prop_row(); ch = bool(STATE.get("chat_mode"))
    last = [{"text": "↩ Back to AI" if ch else "↩ Back", "callback_data": "ci:back"}] + ([{"text": "🚪 Exit AI", "callback_data": "chat:exit"}] if ch else [{"text": "🚪 Exit · Menu", "callback_data": "x:exit"}]) + [{"text": "🗑 Clear", "callback_data": "al:clear"}]
    return text.replace("🔔 ALERTS", "📥 INBOX", 1), {"inline_keyboard": ([pr] if pr else []) + ([row] if row else []) + [last]}

def screen_render(transient=None):
    """Draw the active view (output / AI room / inbox) into the ONE screen message."""
    with _LAYER_LOCK:
        v = STATE.get("view", "out")
        if v == "inbox": t, kb = inbox_view(); mode = None
        elif v == "chat": t, kb = chat_view(); mode = None; t = transient or t
        else:
            dl = STATE.get("disp_last") or {}
            cur = STATE.get("out_cur") or (dl.get("text"), dl.get("kb"), dl.get("mode"))
            t, kb, mode = cur if cur and cur[0] else ("📋 Ready. Use the Menu button below.", with_exit(nav_kb()), None)
            t, kb = _decorate(t, kb)
        _raw_display(t, kb, mode)

def _display_write(text, kb, mode, mid=None):
    # A newer Telegram command/button owns the screen immediately; stale workers cannot redraw over it.
    if _cancelled(): return
    if SINGLE_SCREEN:
        STATE["out_cur"] = (text, kb, mode)
        if STATE.get("view", "out") != "out": return            # an output that arrives while the AI room / inbox is open waits behind it
        text, kb = _decorate(text, kb)
    _raw_display(text, kb, mode, mid)

def _raw_display(text, kb, mode, mid=None):
    """Low-level write of the Output layer; inline keyboards never exceed 20 buttons."""
    kb = _cap_keyboard(kb, 20)
    if not mid: mid = kv_get("disp_mid")
    body = {"chat_id": TG_CHAT_ID, "text": text[:4000]}
    if kb: body["reply_markup"] = kb
    if mode: body["parse_mode"] = mode
    if mid and int(mid) in {int(x) for x in (kv_get("alert_mid"), kv_get("kb_mid"), kv_get("chat_mid")) if str(x or "").isdigit()}:
        mid = None   # never draw the output layer on top of the alert/menu layer
    if mid:
        r = tg_api("editMessageText", {**body, "message_id": int(mid)}, quiet=True)
        desc = str((r or {}).get("description", "")).lower()
        if (r or {}).get("ok") or "not modified" in desc: return
        # A timeout/rate-limit/unknown Telegram response is NOT permission to send another output.
        # Keep the known active message ID and wait for the next user action rather than stacking messages.
        missing = any(k in desc for k in ("message to edit not found", "message_id_invalid"))
        uneditable = "message can't be edited" in desc or "message cannot be edited" in desc or "message is not editable" in desc
        if not (missing or uneditable):
            log(f"show edit deferred mid={mid}: {desc[:120] or 'Telegram response unavailable'}")
            return
        if uneditable and not missing:
            deleted = tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid)}, quiet=True)
            if not (deleted or {}).get("ok"):
                log(f"show replacement deferred: could not remove old output mid={mid}")
                return
        else:
            log(f"show output message missing mid={mid}; creating its replacement")
        kv_set("disp_mid", "")
        mid = None
    r = tg_api("sendMessage", body)
    if r.get("ok"):
        kv_set("disp_mid", r["result"]["message_id"])
        _repost_chat()                                   # the chat layer always stays the lowest of the three

def _cap_keyboard(kb, limit=20):
    """Hard cap every rendered Telegram inline keyboard at 20 buttons."""
    if not isinstance(kb, dict) or "inline_keyboard" not in kb: return kb
    rows = kb.get("inline_keyboard") or []
    flat = [b for row in rows for b in row if isinstance(b, dict)]
    exit_button = next((b for b in flat if b.get("callback_data") == "x:exit"), None)
    chosen = [b for b in flat if b.get("callback_data") != "x:exit"][:max(0, limit - (1 if exit_button else 0))]
    if exit_button: chosen.append(exit_button)
    return {"inline_keyboard": [chosen[i:i+2] for i in range(0, len(chosen), 2)]}

def with_exit(kb):
    """Every output carries Exit, with no more than 20 buttons in total."""
    rows = list((kb or {}).get("inline_keyboard", []))
    if not any(b.get("callback_data") == "x:exit" for r in rows for b in r): rows.append([{"text": "🚪 Exit · Back to Menu", "callback_data": "x:exit"}])
    return _cap_keyboard({"inline_keyboard": rows}, 20)

def _cancelled():
    """True when this background job was cancelled by Exit: its display is dropped (orders already sent are never interrupted)."""
    g = getattr(_L, "gen", None)
    return g is not None and g != STATE.get("cancel_gen", 0)

def show(text, kb=None, mode=None, mid=None, page=None):
  with _LAYER_LOCK:
    if _cancelled(): return
    text = str(text)
    try:
        lb = live_bal(True)
        if lb and "Total:" not in text[:400] and STATE.get("ui_mode") != "longterm" and not text.startswith(("💰", "🌱 LONG TERM")): text = lb + "\n" + text
    except Exception as _e: _swallow(_e)
    w = STATE.get("work")
    if w: w["done"] = True                         # a real result replaces the "working" text
    if kb is None: kb = nav_kb()                  # every output carries the navigation keys
    kb = with_exit(kb)
    if len(text) > PAGE_CHARS or text.count("\n") + 1 > PAGE_LINES:
        pages = split_pages(text, html_mode=bool(mode))
        if len(pages) > 1:
            STATE["pg"] = {"text": text, "kb": kb, "mode": mode}
            i = min(max(page or 0, 0), len(pages) - 1); STATE["pg_i"] = i
            text = f"{pages[i]}\n\n📄 {i+1}/{len(pages)}"; kb = pager_kb(kb, i, len(pages))
        elif page is None: STATE["pg"] = None
    elif page is None: STATE["pg"] = None
    STATE["disp_last"] = {"text": text, "kb": kb, "mode": mode}
    kv_set("disp_last_at", str(int(time.time())))  # reset the 2-minute output-clear clock on every fresh result
    _display_write(text, kb, mode, mid)
    janitor()

# ---- "working" text: never wait silently, never show old buttons while processing ----
_WORK_N = [0]
WORK_LABELS = {"/tracked": "Tracked coins / recoveries", "/portfolio": "Holdings", "/holdings": "Holdings", "/status": "Holdings", "/reserve": "Reserve", "/release_reserve": "Release reserve", "/lock_reserve": "Lock reserve", "/markets": "Markets", "/dust": "Convert small balances to BGB", "/convertbgb": "Convert small balances to BGB", "/system": "System panel", "/positions": "Holdings & positions", "/pnl": "Profit & Loss",
               "/history": "Trade history", "/audit": "Audit", "/health": "AI health", "/doctor": "AI Doctor", "/fixai": "AI repair", "/momentum": "Momentum scan", "/gates": "Market gates",
               "/stats": "Statistics", "/buy": "Buy menu", "/sell": "Sell menu", "/start": "Start", "/pause": "Pause", "/resume": "Resume", "/break": "Emergency break", "/search": "Coin search"}
FAST_CMDS = ("/menu", "/exit", "/next", "/prev", "/chat", "/newchat", "/clearchat", "/sell", "/pause", "/resume")
FAST_CB = ("x:", "dr:ask", "m:", "cg:", "cf:", "sc:", "pr:", "pg:", "bz:", "sl:", "ap:", "al:", "chat:", "cp:", "ci:", "ip:", "pp:off", "pp:reset", "sys:pause", "sys:resume")
CB_LABELS = {"pf:r": "Holdings", "sys:status": "Holdings", "sys:panel": "System panel", "sys:audit": "Audit", "sys:health": "AI health", "sys:doctor": "AI Doctor", "sys:fixai": "AI repair",
             "sys:stats": "Statistics", "sys:gates": "Market gates", "sys:break": "Emergency break", "moms": "Momentum list", "m:paper": "Paper mode", "cx:go": "Cancelling orders", "du:confirm": "Converting small balances to BGB", "a:dust": "Eligible BGB dust balances"}

def _cb_label(data):
    if data in CB_LABELS: return CB_LABELS[data]
    try:
        for _t, items in MENUS.values():
            for lab, cb in items:
                if cb == data: return lab.split(" ", 1)[-1]
    except NameError: pass
    if data.startswith(("mk:", "mkr:")): return "Buy advice"
    if data.startswith("analyze:"): return "Analysis of " + data.split(":", 1)[1].upper()
    if data.startswith("sy:"): return "Selling " + data[3:].upper()
    if data.startswith("by:"): return "Buying " + data.split(":")[1].upper()
    if data.startswith("sq:"): return "Searching " + data[3:].upper()
    return "your request"

def work_begin(label, mid=None):
    """Replace the Output layer by plain 'working' text (all buttons removed) until the real result arrives; a ticker shows it is alive."""
    if _cancelled(): return None
    mid = mid or kv_get("disp_mid")
    with _LAYER_LOCK:
        _WORK_N[0] += 1; w = {"id": _WORK_N[0], "label": label, "t": time.time(), "done": False}; STATE["work"] = w
        _display_write(f"⏳ {label}…\nWorking, the result will appear here.", with_exit({"inline_keyboard": []}), None, mid)
    def tick():
        while True:
            time.sleep(3)
            with _LAYER_LOCK:
                if w["done"] or STATE.get("work") is not w: return
                _display_write(f"⏳ {label}… {int(time.time() - w['t'])}s\nStill working.", with_exit({"inline_keyboard": []}), None, mid)
    threading.Thread(target=tick, daemon=True).start()
    return w

def work_end(w):
    """Guarantee the Output layer never stays on 'working': if nothing replaced it, put back the last screen or say it is done."""
    if not w or _cancelled(): return
    with _LAYER_LOCK:
        if STATE.get("work") is w: STATE["work"] = None
        if w["done"]: return
        w["done"] = True
        last = STATE.get("disp_last")
        if last and last.get("text") and not str(last["text"]).startswith("⏳"): _display_write(last["text"], last.get("kb"), last.get("mode"))
        else: _display_write(f"✅ {w['label']} done. Details are in the Alerts layer above.", with_exit(nav_kb()), None)

def inline(rows): return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in r] for r in rows]}

# ---------------- DATABASE ----------------
def _db_path(live=False):
    return DB_PATH[:-3] + "_paper.db" if (PAPER["on"] and not live and DB_PATH.endswith(".db")) else (DB_PATH + "_paper" if PAPER["on"] and not live else DB_PATH)

def conn(live=False):
    path = _db_path(live)
    folder = os.path.dirname(os.path.abspath(path))
    if folder: os.makedirs(folder, exist_ok=True)
    c = sqlite3.connect(path, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA busy_timeout=30000")
    c.execute("PRAGMA synchronous=NORMAL")
    return c

def _create_long_term_schema(c):
    """Create isolated Long Term research, reserve, position and audit tables; never shares Normal positions."""
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_coins (
        symbol TEXT PRIMARY KEY, base TEXT NOT NULL, chain TEXT DEFAULT '',
        contract_address TEXT DEFAULT '', coingecko_id TEXT DEFAULT '',
        defillama_slug TEXT DEFAULT '', github_repo TEXT DEFAULT '',
        official_disclosure_url TEXT DEFAULT '', marked_at INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'MARKED', notes TEXT DEFAULT '')""")
    for col, typ in (("coingecko_id", "TEXT DEFAULT ''"), ("defillama_slug", "TEXT DEFAULT ''"),
                     ("github_repo", "TEXT DEFAULT ''"), ("official_disclosure_url", "TEXT DEFAULT ''")):
        try: c.execute(f"ALTER TABLE long_term_coins ADD COLUMN {col} {typ}")
        except Exception as _e: _swallow(_e)
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_raw_data (
        symbol TEXT NOT NULL, source TEXT NOT NULL, field TEXT NOT NULL,
        value_json TEXT, source_url TEXT DEFAULT '', observed_at INTEGER NOT NULL,
        expires_at INTEGER, verified INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(symbol,source,field,observed_at))""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_lt_raw_symbol_source ON long_term_raw_data(symbol,source,observed_at)")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_observations (
        id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, criterion TEXT NOT NULL,
        score REAL, evidence TEXT NOT NULL, source TEXT NOT NULL, source_url TEXT DEFAULT '',
        observed_at INTEGER NOT NULL, expires_at INTEGER, verified INTEGER NOT NULL DEFAULT 0)""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_lt_obs_symbol_criterion ON long_term_observations(symbol,criterion,observed_at)")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_reserve_ledger (
        id INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT NOT NULL, amount_usdt REAL NOT NULL,
        fee_usdt REAL NOT NULL DEFAULT 0, reference TEXT DEFAULT '', created_at INTEGER NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_positions (
        symbol TEXT PRIMARY KEY, quantity REAL NOT NULL, avg_entry REAL NOT NULL,
        invested_usdt REAL NOT NULL, opened_at INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'OPEN')""")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_paper_wallet (
        id INTEGER PRIMARY KEY CHECK(id=1), initial_usdt REAL NOT NULL,
        free_usdt REAL NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_paper_prices (
        symbol TEXT NOT NULL, candle_at INTEGER NOT NULL, open REAL NOT NULL,
        high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
        observed_at INTEGER NOT NULL, PRIMARY KEY(symbol,candle_at))""")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_paper_state (
        symbol TEXT PRIMARY KEY, peak_price REAL NOT NULL DEFAULT 0,
        last_exit_at INTEGER NOT NULL DEFAULT 0, last_action TEXT DEFAULT '',
        last_action_at INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_orders (
        order_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, side TEXT NOT NULL,
        amount REAL NOT NULL, price REAL, fee_usdt REAL DEFAULT 0, status TEXT NOT NULL,
        created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_cycles (
        id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, cycle_no INTEGER NOT NULL,
        buy_at INTEGER, sell_at INTEGER, buy_price REAL, sell_price REAL,
        quantity REAL, fees_usdt REAL DEFAULT 0, net_pnl_usdt REAL, exit_reason TEXT DEFAULT '')""")
    c.execute("""CREATE TABLE IF NOT EXISTS data_source_health (
        source TEXT PRIMARY KEY, status TEXT NOT NULL, last_success INTEGER,
        last_error TEXT DEFAULT '', failures INTEGER NOT NULL DEFAULT 0)""")
    c.execute("""CREATE TABLE IF NOT EXISTS long_term_source_health (
        symbol TEXT NOT NULL, source TEXT NOT NULL, status TEXT NOT NULL,
        last_success INTEGER, last_error TEXT DEFAULT '', failures INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(symbol,source))""")
    c.execute("""CREATE TABLE IF NOT EXISTS scanner_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT, started_at INTEGER NOT NULL,
        finished_at INTEGER, status TEXT NOT NULL, stage TEXT DEFAULT '',
        symbols_seen INTEGER DEFAULT 0, error TEXT DEFAULT '')""")
    c.execute("""CREATE TABLE IF NOT EXISTS rotation_reviews (
        id INTEGER PRIMARY KEY AUTOINCREMENT, reviewed_at INTEGER NOT NULL,
        held_symbol TEXT NOT NULL, held_verdict TEXT NOT NULL,
        replacement_symbol TEXT NOT NULL, replacement_score REAL,
        status TEXT NOT NULL, reason TEXT NOT NULL)""")

def init_db():
    c = conn()
    c.execute('''CREATE TABLE IF NOT EXISTS positions (symbol TEXT PRIMARY KEY, entry_price REAL, quantity REAL, stop_loss REAL, peak_price REAL, opened_at INTEGER, tp1_done INTEGER DEFAULT 0)''')
    for col, typ in [("tp1_done", "INTEGER DEFAULT 0"), ("tp1_price", "REAL"), ("trail_pct", "REAL"), ("kind", "TEXT DEFAULT 'pullback'"), ("entry_fee_usdt", "REAL DEFAULT 0"), ("entry_fee_estimated", "INTEGER DEFAULT 0")]:
        try: c.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")
        except Exception as _e: _swallow(_e)
    c.execute('''CREATE TABLE IF NOT EXISTS daily (day TEXT PRIMARY KEY, start_equity REAL, pnl REAL)''')
    c.execute('''CREATE TABLE IF NOT EXISTS trades (ts INTEGER, symbol TEXT, entry REAL, exit REAL, qty REAL, pnl REAL, reason TEXT)''')
    for col, typ in [("gross_pnl", "REAL DEFAULT 0"), ("entry_fee_usdt", "REAL DEFAULT 0"), ("exit_fee_usdt", "REAL DEFAULT 0"), ("fill_verified", "INTEGER DEFAULT 1"), ("fee_estimated", "INTEGER DEFAULT 0"), ("kind", "TEXT")]:
        try: c.execute(f"ALTER TABLE trades ADD COLUMN {col} {typ}")
        except Exception as _e: _swallow(_e)
    c.execute('''CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)''')
    c.execute('''CREATE TABLE IF NOT EXISTS coins (base TEXT PRIMARY KEY, status TEXT, reason TEXT, price REAL, pct REAL, vol REAL, first_seen INTEGER, last_seen INTEGER)''')
    c.execute("CREATE TABLE IF NOT EXISTS coin_history (base TEXT NOT NULL, bucket INTEGER NOT NULL, price REAL, pct REAL, vol REAL, PRIMARY KEY(base,bucket))")
    c.execute("CREATE INDEX IF NOT EXISTS idx_coin_history_bucket ON coin_history(bucket)")
    _create_long_term_schema(c)
    c.execute("CREATE TABLE IF NOT EXISTS coin_watch (symbol TEXT PRIMARY KEY, status TEXT, reason TEXT, price REAL, change_pct REAL, rsi REAL, ma5 REAL, ma10 REAL, last_seen INTEGER, stopped_at INTEGER DEFAULT 0, dca_done INTEGER DEFAULT 0)")
    for col, typ in [("dca_done", "INTEGER DEFAULT 0"), ("last_dca_at", "INTEGER DEFAULT 0")]:
        try: c.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")
        except Exception as _e: _swallow(_e)
    c.execute("PRAGMA journal_mode=WAL")
    c.commit(); c.close()
    # In Paper Mode, positions/trades use the paper DB, but shared Telegram and
    # safety keys are deliberately stored in the live DB via conn(True).
    # Ensure that DB has its kv table before any kv_get/kv_set call.
    if PAPER.get("on"):
        live_c = conn(True)
        try:
            live_c.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
            # The market catalog and hourly history are shared across Paper Mode
            # and public market-data scanners, which access them through conn(True).
            live_c.execute("""CREATE TABLE IF NOT EXISTS coins (base TEXT PRIMARY KEY, status TEXT, reason TEXT, price REAL, pct REAL, vol REAL, first_seen INTEGER, last_seen INTEGER)""")
            live_c.execute("""CREATE TABLE IF NOT EXISTS coin_history (base TEXT NOT NULL, bucket INTEGER NOT NULL, price REAL, pct REAL, vol REAL, PRIMARY KEY(base,bucket))""")
            live_c.execute("CREATE INDEX IF NOT EXISTS idx_coin_history_bucket ON coin_history(bucket)")
            _create_long_term_schema(live_c)
            live_c.execute("""CREATE TABLE IF NOT EXISTS live_holdings (coin TEXT PRIMARY KEY, symbol TEXT, amount REAL NOT NULL, price REAL, value_usdt REAL, checked_at INTEGER NOT NULL)""")
            live_c.commit()
        finally:
            live_c.close()
    global BOT_PAUSED
    BOT_PAUSED = (kv_get("bot_paused", "0") == "1") or (kv_get("circuit_breaker", "0") == "1")
    STATE["breaker"] = kv_get("circuit_breaker", "0") == "1"

# ---------------- GITHUB BACKUP / RESTORE (the database survives deploys, restarts and uploaded versions) ----------------
# Set GITHUB_TOKEN (a token with "Contents: read and write" on the repo) in Render. GITHUB_REPO is optional (Render's own repo is used).
# Backups go to their own branch (default "bot-backup"), so they never trigger a Render redeploy. Before anything starts, the bot checks the local database:
# missing, empty or damaged -> it is restored from the backup branch. A damaged file is kept aside as *.bad-<time>, never deleted.
GH_TOKEN = os.getenv("GITHUB_TOKEN", "").strip()
GH_REPO = (os.getenv("GITHUB_REPO") or os.getenv("RENDER_GIT_REPO_SLUG") or "").strip().strip("/")
if GH_REPO.startswith("http"): GH_REPO = "/".join(GH_REPO.rstrip("/").removesuffix(".git").split("/")[-2:])
GH_BRANCH = os.getenv("GITHUB_BACKUP_BRANCH", "bot-backup").strip() or "bot-backup"
BACKUP_MIN = max(2, _eint("BACKUP_MINUTES", "3"))
_BK = {"hash": {}, "ok": None, "t": 0.0, "err": "", "restored": "", "checked": {}}

def gh_on(): return bool(GH_TOKEN and GH_REPO)

def _gh(method, path, **kw):
    h = {"Authorization": f"Bearer {GH_TOKEN}", "Accept": kw.pop("accept", "application/vnd.github+json"), "X-GitHub-Api-Version": "2022-11-28"}
    return requests.request(method, f"https://api.github.com/repos/{GH_REPO}{path}", headers=h, timeout=30, **kw)

def _gh_branch():
    r = _gh("GET", f"/git/ref/heads/{GH_BRANCH}")
    if r.status_code == 200: return
    if r.status_code != 404: raise RuntimeError(f"GitHub {r.status_code}: {r.text[:80]}")
    d = _gh("GET", ""); d.raise_for_status(); base = d.json().get("default_branch", "main")
    b = _gh("GET", f"/git/ref/heads/{base}"); b.raise_for_status()
    c = _gh("POST", "/git/refs", json={"ref": f"refs/heads/{GH_BRANCH}", "sha": b.json()["object"]["sha"]})
    if c.status_code not in (200, 201, 422): raise RuntimeError(f"cannot create branch {GH_BRANCH}: {c.status_code} {c.text[:80]}")

def _gh_put(name, data, msg):
    sha = None
    g = _gh("GET", f"/contents/{name}", params={"ref": GH_BRANCH})
    if g.status_code == 200: sha = g.json().get("sha")
    body = {"message": msg, "content": base64.b64encode(data).decode(), "branch": GH_BRANCH}
    if sha: body["sha"] = sha
    r = _gh("PUT", f"/contents/{name}", json=body)
    if r.status_code not in (200, 201): raise RuntimeError(f"GitHub {r.status_code}: {r.text[:100]}")

def _gh_get(name):
    r = _gh("GET", f"/contents/{name}", params={"ref": GH_BRANCH}, accept="application/vnd.github.raw+json")
    if r.status_code == 404: return None
    if r.status_code != 200: raise RuntimeError(f"GitHub {r.status_code}: {r.text[:100]}")
    return r.content

def _db_rows(path):
    """(is_healthy, rows_of_user_data) for a database file."""
    try:
        c = sqlite3.connect(path, timeout=10)
        try:
            if c.execute("PRAGMA integrity_check").fetchone()[0] != "ok": return False, 0
            names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            n = sum(c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("positions", "trades", "daily", "kv") if t in names)
            return True, n
        finally: c.close()
    except Exception: return False, 0

def _snapshot(path):
    """A consistent copy of a live database (safe while the bot is writing), gzipped."""
    import gzip, tempfile
    tmp = tempfile.mktemp(suffix=".db")
    try:
        src = sqlite3.connect(path, timeout=30); dst = sqlite3.connect(tmp)
        try: src.backup(dst)
        finally: dst.close(); src.close()
        c = sqlite3.connect(tmp)
        try:     # the coin catalog and the downloaded ticker lists are rebuilt within minutes at start: keep them out of the backup (smaller, and no change every minute)
            try: c.execute("DELETE FROM coins")
            except Exception as _e: _swallow(_e)
            try: c.execute("DELETE FROM kv WHERE k IN ('us_tickers','stock_tokens') OR k LIKE 'paper:us_tickers%' OR k LIKE 'paper:stock_tokens%'")
            except Exception as _e: _swallow(_e)
            c.commit()
            import hashlib
            h = hashlib.sha1()      # hash of the CONTENT (not the file bytes), ignoring Telegram message ids, so only real changes cause a new commit
            names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            for t in ("positions", "trades", "daily", "kv"):
                if t not in names: continue
                try:
                    for r in c.execute(f"SELECT * FROM {t} ORDER BY 1"):
                        if t == "kv" and str(r[0]).startswith(("disp_", "alert_mid", "kb_")): continue
                        h.update(repr(tuple(r)).encode())
                except Exception as _e: _swallow(_e)
            c.execute("VACUUM")
        finally: c.close()
        return gzip.compress(open(tmp, "rb").read(), 6, mtime=0), h.hexdigest()
    finally:
        try: os.remove(tmp)
        except Exception as _e: _swallow(_e)

def _db_files():
    out = {"sniper.db.gz": DB_PATH}
    pp = DB_PATH[:-3] + "_paper.db" if DB_PATH.endswith(".db") else DB_PATH + "_paper"
    # Paper Mode has its own position/trade database; include it even after an
    # ephemeral deploy so its GitHub backup can be restored when the local file is absent.
    if PAPER.get("on") or os.path.exists(pp): out["sniper_paper.db.gz"] = pp
    return out

def backup_now(force=False):
    """Upload the database(s) to the backup branch. Returns a one-line status."""
    if not gh_on(): return "GitHub backup is OFF (set GITHUB_TOKEN in Render)"
    import hashlib
    try:
        _gh_branch(); done = 0
        for name, path in _db_files().items():
            ok, n = _db_rows(path)
            if not ok or not os.path.exists(path): continue
            if not _BK["checked"].get(name): return "backup waiting: restore from GitHub was not confirmed yet (the good copy is kept)"
            data, hsh = _snapshot(path)
            if not force and _BK["hash"].get(name) == hsh: continue
            _gh_put(name, data, f"bot backup {time.strftime('%Y-%m-%d %H:%M', time.gmtime())} UTC"); _BK["hash"][name] = hsh; done += 1
        _BK.update(ok=True, t=time.time(), err="")
        return f"backup OK ({done} file(s) sent to branch {GH_BRANCH})" if done else "backup OK (nothing changed)"
    except Exception as e:
        _BK.update(ok=False, err=str(e)[:120]); return f"backup FAILED: {str(e)[:120]}"

def db_boot():
    """Runs before anything opens the database: restore a missing / empty / damaged file from GitHub, quarantine a damaged one, then create tables."""
    import gzip, tempfile
    for name, path in _db_files().items():
        try:
            exists = os.path.exists(path) and os.path.getsize(path) > 0
            ok, n = _db_rows(path) if exists else (False, 0)
            if exists and not ok:
                bad = f"{path}.bad-{int(time.time())}"
                try: os.replace(path, bad); log(f"DB damaged: kept as {bad}")
                except Exception as _e: _swallow(_e)
                for ext in ("-wal", "-shm"):
                    try: os.remove(path + ext)
                    except Exception as _e: _swallow(_e)
                exists = False
            if exists and n > 3: _BK["checked"][name] = True            # a real, healthy local database
            if (not exists or n <= 3) and gh_on():
                raw = None
                for _try in range(4):                                       # GitHub hiccup at boot: wait and try again instead of starting with an empty database
                    try: raw = _gh_get(name); _BK["checked"][name] = True; break
                    except Exception as e:
                        log(f"restore try {_try + 1}: {str(e)[:80]}"); time.sleep(4 * (_try + 1))
                if not _BK["checked"].get(name): raise RuntimeError("GitHub unreachable at start; uploads stay blocked so the good backup is not overwritten")
                _BK["checked"][name] = True           # GitHub answered (a backup, or "none yet"); if it raised, this stays unset and uploads stay blocked
                if raw:
                    folder = os.path.dirname(os.path.abspath(path)) or "."
                    os.makedirs(folder, exist_ok=True)
                    fd, tmp = tempfile.mkstemp(prefix=".sniper-restore-", suffix=".db", dir=folder)
                    try:
                        with os.fdopen(fd, "wb") as out:
                            out.write(gzip.decompress(raw)); out.flush(); os.fsync(out.fileno())
                        ok2, n2 = _db_rows(tmp)
                        if ok2 and n2 > n:
                            for ext in ("", "-wal", "-shm"):
                                try: os.remove(path + ext)
                                except Exception as _e: _swallow(_e)
                            os.replace(tmp, path); tmp = None
                            _BK["restored"] += f"{name} ({n2} rows) "; log(f"DB restored from GitHub backup: {name}")
                    finally:
                        if tmp:
                            try: os.remove(tmp)
                            except Exception as _e: _swallow(_e)
        except Exception as e: log(f"db_boot {name}: {str(e)[:100]}")
    try: init_db()
    except Exception as e:
        log(f"init_db failed ({e}); starting with a fresh database")
        try: os.replace(DB_PATH, f"{DB_PATH}.bad-{int(time.time())}")
        except Exception as _e: _swallow(_e)
        init_db()

def _backup_loop():
    time.sleep(60)
    while True:
        r = backup_now()
        if _BK["ok"] is False and time.time() - STATE.get("bk_alert", 0) > 6 * 3600:
            STATE["bk_alert"] = time.time(); send_alert("⚠️ GitHub backup failed: " + _BK["err"] + "\nCheck GITHUB_TOKEN (Contents: read & write) and GITHUB_REPO in Render.", layer="alert")
        threading.Event().wait(BACKUP_MIN * 60)

def backup_status():
    if not gh_on(): return "💾 BACKUP: OFF\nAdd GITHUB_TOKEN in Render (token with Contents: read & write on your repo). Backups then go to branch " + GH_BRANCH + " and are restored automatically at start."
    ago = f"{int((time.time() - _BK['t']) / 60)} min ago" if _BK["t"] else "not yet"
    return f"💾 BACKUP: {'✅ OK' if _BK['ok'] else '⚠️ ' + (_BK['err'] or 'waiting for first run')}\nRepo {GH_REPO} · branch {GH_BRANCH} · every {BACKUP_MIN} min · last {ago}" + (f"\n♻️ Restored at start: {_BK['restored']}" if _BK["restored"] else "")

_SHARED_KV = ("alert_", "disp_", "kb_", "cfg:", "shortcuts", "chat_ids", "lessons", "brief:", "bot_paused", "circuit_breaker", "paper_", "untradable", "newtok", "us_tickers", "stock_")   # same in live and paper mode
def _kvk(k): return k if (not PAPER["on"] or str(k).startswith(_SHARED_KV)) else "paper:" + str(k)   # cooldowns, daily lock, momentum counter... are separate in paper mode
def kv_get(k, d=None):
    c = conn(True); r = c.execute("SELECT v FROM kv WHERE k=?", (_kvk(k),)).fetchone(); c.close(); return r['v'] if r else d
def kv_set(k, v):
    c = conn(True); c.execute("INSERT OR REPLACE INTO kv VALUES (?,?)", (_kvk(k), str(v))); c.commit(); c.close()
    if str(k).startswith(("cfg:", "stock_allow", "stock_block", "bot_paused", "paper_", "shortcuts")): backup_soon()

def backup_soon(delay=6):
    """A setting just changed: push the database to GitHub within seconds, so a restart can never bring back an older copy of your settings."""
    try:
        if not gh_on() or STATE.get("bk_pending"): return
        STATE["bk_pending"] = True
        def go():
            try: time.sleep(delay); backup_now(True)
            except Exception as e: log(f"backup_soon: {str(e)[:80]}")
            finally: STATE["bk_pending"] = False
        threading.Thread(target=go, daemon=True).start()
    except Exception as _e: _swallow(_e)
# ---------------- PAPER MODE (virtual money, real prices, same strategy code) ----------------
PAPER_START_USDT = max(10.0, _efloat("PAPER_START_USDT", "100"))
PAPER_SLIPPAGE_PCT = max(0.0, _efloat("PAPER_SLIPPAGE_PCT", "0.05"))   # every simulated market fill is this much worse than the quote
PAPER_LOCK = threading.RLock()

def _paper_wallet_get():
    # Qualification simulation uses one stable virtual wallet in both account modes.
    c = conn(True)
    try:
        r = c.execute("SELECT v FROM kv WHERE k=?", ("paper:paper_wallet",)).fetchone()
        return r["v"] if r else ""
    finally: c.close()

def _paper_wallet_set(value):
    c = conn(True)
    try:
        c.execute("INSERT OR REPLACE INTO kv VALUES (?,?)", ("paper:paper_wallet", str(value)))
        c.commit()
    finally: c.close()

class PaperEx:
    """A simulated account. Prices, candles and markets come from the real exchange; balances, orders, stops and fees are simulated.
    The bot's own buy/sell/stop code runs unchanged on top of it, so paper results show what the real code would have done."""
    def _w(self):
        try: w = json.loads(_paper_wallet_get() or "")
        except Exception: w = None
        if not isinstance(w, dict) or "free" not in w: w = {"free": {"USDT": PAPER_START_USDT}, "orders": [], "nid": 1, "start": PAPER_START_USDT}
        return w
    def _save(self, w): _paper_wallet_set(json.dumps(w))
    def _quote(self, sym, side):
        t = REAL.fetch_ticker(sym); last = float(t.get("last") or 0)
        q = float((t.get("ask") if side == "buy" else t.get("bid")) or last or 0)
        if q <= 0: raise RuntimeError(f"paper: no price for {sym}")
        return q * (1 + PAPER_SLIPPAGE_PCT / 100) if side == "buy" else q * (1 - PAPER_SLIPPAGE_PCT / 100)
    def _order(self, w, sym, side, px, qty, fee_cur, fee, status="closed", **extra):
        oid = f"P{w['nid']}"; w["nid"] += 1
        o = {"id": oid, "symbol": sym, "side": side, "status": status, "average": px, "price": px, "filled": qty, "amount": qty, "cost": px * qty,
             "fee": {"currency": fee_cur, "cost": fee}, "fees": [], "ts": time.time(), **extra}
        return o
    def fetch_balance(self, params=None):
        with PAPER_LOCK:
            f = {k: v for k, v in self._w()["free"].items() if v > 1e-12 or k == "USDT"}
            return {"free": dict(f), "used": {k: 0.0 for k in f}, "total": dict(f)}
    def create_market_buy_order(self, sym, cost, params=None):
        with PAPER_LOCK:
            w = self._w(); cost = float(cost); coin = sym.split("/")[0]
            if cost <= 0 or cost > w["free"].get("USDT", 0) + 1e-9: raise RuntimeError(f"paper: insufficient USDT (${w['free'].get('USDT', 0):.2f}) for ${cost:.2f}")
            px = self._quote(sym, "buy"); filled = round(cost / px, 8); rate = _fee_rate(sym); feeq = round(filled * rate, 8)
            w["free"]["USDT"] = round(w["free"]["USDT"] - cost, 8); w["free"][coin] = round(w["free"].get(coin, 0) + filled - feeq, 8)
            o = self._order(w, sym, "buy", px, filled, coin, feeq, cost=cost); self._save(w); return o
    def create_market_sell_order(self, sym, qty, params=None):
        with PAPER_LOCK:
            w = self._w(); coin = sym.split("/")[0]; qty = float(qty)
            if qty <= 0 or qty > w["free"].get(coin, 0) * (1 + 1e-9) + 1e-12: raise RuntimeError(f"paper: not enough {coin} to sell")
            qty = min(qty, w["free"].get(coin, 0)); px = self._quote(sym, "sell"); gross = qty * px; fee = gross * _fee_rate(sym)
            w["free"][coin] = round(w["free"].get(coin, 0) - qty, 8)
            if w["free"][coin] <= 1e-12: w["free"].pop(coin, None)
            w["free"]["USDT"] = round(w["free"].get("USDT", 0) + gross - fee, 8)
            o = self._order(w, sym, "sell", px, qty, "USDT", fee); self._save(w); return o
    def create_order(self, sym, typ, side, qty, price=None, params=None):
        params = params or {}
        if side == "sell" and params.get("triggerPrice") is not None:
            with PAPER_LOCK:
                w = self._w(); oid = f"P{w['nid']}"; w["nid"] += 1
                w["orders"].append({"id": oid, "symbol": sym, "side": "sell", "status": "open", "amount": float(qty), "triggerPrice": float(params["triggerPrice"]), "ts": time.time(), "chk": time.time()})
                w["orders"] = w["orders"][-300:]; self._save(w); return {"id": oid}
        raise RuntimeError("paper: only trigger sells are supported through create_order")
    def _view(self, o): return {**o, "info": {"triggerPrice": o["triggerPrice"], "size": o["amount"]}}
    def fetch_open_orders(self, sym=None, since=None, limit=None, params=None):
        if not (params or {}).get("trigger"): return []
        with PAPER_LOCK: return [self._view(o) for o in self._w()["orders"] if o["status"] == "open" and (sym is None or o["symbol"] == sym)]
    def cancel_order(self, oid, sym=None, params=None):
        with PAPER_LOCK:
            w = self._w()
            for o in w["orders"]:
                if o["id"] == oid and o["status"] == "open": o["status"] = "canceled"; self._save(w); return self._view(o)
        raise RuntimeError(f"paper: order {oid} not found")
    def fetch_order(self, oid, sym=None, params=None):
        with PAPER_LOCK:
            for o in self._w()["orders"]:
                if o["id"] == oid: return self._view(o)
        raise RuntimeError(f"paper: order {oid} not found")
    def fetch_my_trades(self, sym=None, since=None, limit=None, params=None): return []
    def fetch_closed_orders(self, sym=None, since=None, limit=None, params=None):
        with PAPER_LOCK: return [self._view(o) for o in self._w()["orders"] if o["status"] == "closed" and (sym is None or o["symbol"] == sym)]
    fetch_orders = fetch_closed_orders
    def tick(self):
        """Fire simulated stop orders from real prices: a stop triggers when the last price OR any 1-minute low since the last check touched it."""
        n = 0
        with PAPER_LOCK:
            w = self._w(); changed = False
            for o in w["orders"]:
                if o["status"] != "open": continue
                sym = o["symbol"]; coin = sym.split("/")[0]
                try:
                    last = float(REAL.fetch_ticker(sym).get("last") or 0)
                    lows = [float(c[3]) for c in (REAL.fetch_ohlcv(sym, "1m", limit=6) or []) if c and c[3] is not None and c[0] / 1000 >= o.get("chk", o["ts"]) - 60]
                except Exception as e: log(f"paper tick {sym}: {str(e)[:80]}"); continue
                o["chk"] = time.time(); changed = True
                trig = o["triggerPrice"]
                if last <= 0 or not (last <= trig or (lows and min(lows) <= trig)): continue
                qty = min(o["amount"], w["free"].get(coin, 0))
                base = (trig if last >= trig else last) * (1 - PAPER_SLIPPAGE_PCT / 100)
                if qty <= 1e-12: o["status"] = "canceled"; continue
                gross = qty * base; fee = gross * _fee_rate(sym)
                w["free"][coin] = round(w["free"].get(coin, 0) - qty, 8)
                if w["free"][coin] <= 1e-12: w["free"].pop(coin, None)
                w["free"]["USDT"] = round(w["free"].get("USDT", 0) + gross - fee, 8)
                o.update(status="closed", filled=qty, average=base, price=base, cost=gross, fee={"currency": "USDT", "cost": fee}, fees=[], ts=time.time()); n += 1
            if changed: self._save(w)
        return n
PAPER_EX = PaperEx()

def paper_tick():
    try: return PAPER_EX.tick()
    except Exception as e: log(f"paper tick err {e}"); return 0

def _ptag(): return "📝 PAPER MODE · virtual money, no real orders\n" if PAPER["on"] else ""

def paper_summary():
    w = PAPER_EX._w(); eq = equity(); start = float(w.get("start") or PAPER_START_USDT)
    c = conn(); n = c.execute("SELECT COUNT(*) FROM trades").fetchone()[0]; c.close()
    return w, eq, start, n

def set_paper(on):
    """Switch between isolated paper/live ledgers; live mode requires the deployment flag."""
    with EXEC_LOCK:
        if not on:
            if not LIVE_TRADING_ENABLED:
                return False, "⛔ Live mode remains locked. Set LIVE_TRADING_ENABLED=1 in Render first."
            if not PAPER["on"]:
                return True, "⚠️ LIVE MODE is already ON. Aggregate live-buy cap: 10% of available USDT capital."
            PAPER["on"] = False
            kv_set("paper_mode", "0")
            init_db()
            for k in ("gates", "gate_rows", "momentum", "monitor", "best"): STATE[k] = [] if k in ("gates", "gate_rows", "momentum") else None
            STATE["daily_equity_alert"] = False; STATE.pop("equity_error", None); _TICKS["t"] = 0; _VC.clear()
            STATE["last_stop_check"] = 0
            STATE["live_stop_gate"] = bool(get_positions())
            daily_row()
            adopted_before = {p["symbol"] for p in get_positions()}
            if ADOPT_UNTRACKED and not SELL_LEFTOVERS:
                adopt_untracked()
            verify_stops()
            if STATE.get("live_stop_gate"):
                send_alert("🚨 LIVE BUY LOCK: one or more tracked live positions do not yet have a verified exchange stop. Existing positions remain monitored; new buys are blocked until protection is verified.", layer="alert")
            adopted_now = [p["symbol"] for p in get_positions() if p["symbol"] not in adopted_before]
            note = (" Existing wallet coins were adopted for stop/trailing management: " + ", ".join(adopted_now) + ".") if adopted_now else ""
            return True, "⚠️ LIVE MODE ON · real orders enabled. Aggregate live buys are capped at 10% of available USDT capital across all open bot-tracked positions." + note
        if not PAPER["on"]:
            if get_positions():
                return False, "⛔ Cannot switch to Paper while tracked live positions remain open. Close them and verify the live stop orders first."
            try:
                normal_orders = REAL.fetch_open_orders() or []
                trigger_orders = REAL.fetch_open_orders(None, None, None, {"trigger": True}) or []
                if normal_orders or trigger_orders:
                    return False, "⛔ Cannot switch to Paper while live exchange orders remain open. Cancel/resolve them in Bitget first."
            except Exception as e:
                return False, f"⛔ Could not verify live open orders; staying in Live Mode: {str(e)[:100]}"
        PAPER["on"] = True
        kv_set("paper_mode", "1")
        init_db()
        for k in ("gates", "gate_rows", "momentum", "monitor", "best"): STATE[k] = [] if k in ("gates", "gate_rows", "momentum") else None
        STATE["daily_equity_alert"] = False; STATE.pop("equity_error", None); _TICKS["t"] = 0; _VC.clear()
        STATE["live_stop_gate"] = False
        daily_row()
        return True, ("📝 Paper mode ON: virtual $%.0f account, real prices, no real orders." % float(PAPER_EX._w().get("start") or PAPER_START_USDT))

def paper_reset():
    with EXEC_LOCK:
        if not PAPER["on"]: return False, "Not in paper mode."
        c = conn()
        for t in ("positions", "trades", "daily"): c.execute(f"DELETE FROM {t}")
        c.commit(); c.close()
        cc = conn(True); cc.execute("DELETE FROM kv WHERE k LIKE 'paper:%' OR k='paper_wallet'"); cc.commit(); cc.close()
        STATE["daily_equity_alert"] = False; daily_row()
        return True, f"♻️ Paper account reset to ${PAPER_START_USDT:.0f}."

def log_trade(sym, entry, px, qty, pnl, reason, gross_pnl=None, entry_fee_usdt=0.0, exit_fee_usdt=0.0, fill_verified=True, fee_estimated=False, kind=None):
    c = conn()
    c.execute("INSERT INTO trades (ts,symbol,entry,exit,qty,pnl,reason,gross_pnl,entry_fee_usdt,exit_fee_usdt,fill_verified,fee_estimated,kind) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
              (int(time.time()), sym, entry, px, qty, pnl, reason,
               pnl + entry_fee_usdt + exit_fee_usdt if gross_pnl is None else gross_pnl,
               entry_fee_usdt, exit_fee_usdt, int(bool(fill_verified)), int(bool(fee_estimated)), kind))
    c.commit(); c.close()
    backup_soon(10)
    if pnl < 0 and LEARN and (GROQ_KEY or GEMINI_KEY):
        try: threading.Thread(target=_lesson_bg, args=(sym, entry, px, pnl, reason), daemon=True).start()
        except Exception as _e: _swallow(_e)
def get_positions():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM positions")]; c.close(); return rows

def add_position(sym, entry, qty, sl, tp1_price=None, trail_pct=None, kind="pullback", entry_fee_usdt=0.0, entry_fee_estimated=False):
    """Safely consolidate an additional fill instead of replacing an existing tracked position."""
    c = conn()
    c.execute("""INSERT INTO positions (symbol,entry_price,quantity,stop_loss,peak_price,opened_at,tp1_done,tp1_price,trail_pct,kind,entry_fee_usdt,entry_fee_estimated)
                 VALUES (?,?,?,?,?,?,0,?,?,?,?,?)
                 ON CONFLICT(symbol) DO UPDATE SET
                 entry_price=((positions.entry_price*positions.quantity)+(excluded.entry_price*excluded.quantity))/MAX(positions.quantity+excluded.quantity,1e-18),
                 quantity=positions.quantity+excluded.quantity,
                 stop_loss=MAX(positions.stop_loss,excluded.stop_loss),
                 peak_price=MAX(positions.peak_price,excluded.peak_price),
                 tp1_price=COALESCE(positions.tp1_price,excluded.tp1_price),
                 trail_pct=COALESCE(positions.trail_pct,excluded.trail_pct),
                 entry_fee_usdt=COALESCE(positions.entry_fee_usdt,0)+COALESCE(excluded.entry_fee_usdt,0),
                 entry_fee_estimated=MAX(COALESCE(positions.entry_fee_estimated,0),COALESCE(excluded.entry_fee_estimated,0))""",
              (sym, entry, qty, sl, entry, int(time.time()), tp1_price, trail_pct, kind, entry_fee_usdt, int(bool(entry_fee_estimated))))
    c.commit(); c.close()
    backup_soon(10)
    try: watch_coin(sym, "HELD", "Open position")
    except Exception as e: log(f"watch position {sym}: {e}")

def update_position(sym, **kw):
    if not kw: return
    c = conn(); c.execute(f"UPDATE positions SET {','.join(k+'=?' for k in kw)} WHERE symbol=?", (*kw.values(), sym)); c.commit(); c.close()
def remove_position(sym, reason=""):
    c = conn(); c.execute("DELETE FROM positions WHERE symbol=?", (sym,)); c.commit(); c.close()
    backup_soon(10)
def today(): return time.strftime("%Y-%m-%d", time.gmtime())

def _ticker_mark(sym):
    first = None
    try: t = exchange.fetch_ticker(sym) or {}
    except Exception as e: first = e; t = {}
    def extract(row):
        for key in ("last", "close"):
            try:
                v = float(row.get(key) or 0)
                if v > 0: return v
            except (TypeError, ValueError): pass
        try:
            bid, ask = float(row.get("bid") or 0), float(row.get("ask") or 0)
            if bid > 0 and ask >= bid: return (bid + ask) / 2
        except (TypeError, ValueError): pass
        return None
    price = extract(t)
    if price: return price
    try:
        bulk = (exchange.fetch_tickers() or {}).get(sym) or {}
        price = extract(bulk)
        if price: return price
    except Exception:
        if first: raise first
        raise
    raise ValueError(f"No usable market price for {sym}" + (f": {first}" if first else ""))

def _asset_usdt_price(coin):
    coin = str(coin).upper()
    if coin in STABLES: return 1.0
    last_error = None
    for sym in (f"{coin}/USDT", f"{coin}/USDC"):
        if sym not in (exchange.markets or {}): continue
        try:
            px = _ticker_mark(sym)
            if sym.endswith("/USDC"):
                try: px *= _ticker_mark("USDC/USDT")
                except Exception as _e: _swallow(_e)  # conservative peg approximation for USDC
            return px
        except Exception as e: last_error = e
    cross = f"{coin}/BTC"
    if cross in (exchange.markets or {}):
        try: return _ticker_mark(cross) * _ticker_mark("BTC/USDT")
        except Exception as e: last_error = e
    raise ValueError(f"Cannot value {coin}" + (f": {last_error}" if last_error else " (no USDT/USDC/BTC market)"))

def equity():
    """Total spot equity in USDT; never silently excludes an unpriceable nonzero asset."""
    try:
        totals = (exchange.fetch_balance().get("total") or {})
        eq = float(totals.get("USDT", 0) or 0)
        if not math.isfinite(eq) or eq < 0: raise ValueError("invalid USDT balance")
        failures, skipped = [], []
        try: held_bases = {p["symbol"].split("/")[0].upper() for p in get_positions()}
        except Exception: held_bases = set()
        for coin, raw in totals.items():
            coin = str(coin).upper()
            try: amount = float(raw or 0)
            except (TypeError, ValueError): failures.append(coin); continue
            if amount <= 0 or coin == "USDT": continue
            try: eq += amount * _asset_usdt_price(coin)
            except Exception as e:
                # a leftover coin Bitget cannot price (delisted / no USDT market, e.g. SATS, COQ) is skipped and reported;
                # only a coin the bot itself holds a position in must be priceable
                if coin in held_bases: failures.append(f"{coin}: {str(e)[:65]}")
                else: skipped.append(coin)
        STATE["unpriced"] = skipped
        if skipped and time.time() - STATE.get("unpriced_log", 0) > 3600:
            STATE["unpriced_log"] = time.time(); log(f"equity: {len(skipped)} unpriceable leftover coin(s) not counted: {', '.join(skipped[:10])}")
        if failures: raise ValueError("unpriced wallet assets: " + "; ".join(failures[:8]))
        if not math.isfinite(eq) or eq <= 0: raise ValueError("total equity is zero or invalid")
        STATE.pop("equity_error", None)
        return eq
    except Exception as e:
        log(f"equity err {e}"); STATE["equity_error"] = str(e)[:180]; return 0.0

def daily_row():
    c = conn(); r = c.execute("SELECT * FROM daily WHERE day=?", (today(),)).fetchone()
    if not r:
        c.execute("INSERT INTO daily (day,start_equity,pnl) VALUES (?,?,0)", (today(), None)); c.commit()
        r = c.execute("SELECT * FROM daily WHERE day=?", (today(),)).fetchone()
    needs_baseline = not r or r["start_equity"] is None or float(r["start_equity"] or 0) <= 0
    c.close()
    if needs_baseline:
        start = equity()
        if start > 0:
            c = conn(); c.execute("UPDATE daily SET start_equity=? WHERE day=? AND (start_equity IS NULL OR start_equity<=0)", (start, today())); c.commit(); c.close()
            if STATE.get("daily_equity_alert") or kv_get("daily_equity_alert", "0") == "1":
                send_alert(f"✅ Daily equity baseline recovered at ${start:.2f}; protection starts from this valuation. If the database was reset, earlier intraday PnL cannot be reconstructed.", layer="alert")
            STATE["daily_equity_alert"] = False
            try: kv_set("daily_equity_alert", "0")
            except Exception as _e: _swallow(_e)
    c = conn(); r = c.execute("SELECT * FROM daily WHERE day=?", (today(),)).fetchone()
    out = dict(r) if r else {"day": today(), "start_equity": None, "pnl": 0.0}
    c.close(); return out

def record_pnl(pnl):
    daily_row(); c = conn(); c.execute("UPDATE daily SET pnl=pnl+? WHERE day=?", (pnl, today())); c.commit(); c.close()
def _fee_rate(sym):
    try:
        rate = exchange.market(sym).get('taker')
        return float(rate) if rate is not None and float(rate) >= 0 else 0.001
    except Exception: return 0.001

def _estimated_fee(sym, notional):
    return max(0.0, float(notional or 0) * _fee_rate(sym))

_TK5 = {}
def _tick5(sym):
    """Ticker cached 5 s, so the daily-loss check (run before every buy) does not call the exchange for every open position each time."""
    c = _TK5.get(sym)
    if c and time.time() - c[0] < 5: return c[1]
    try: t = exchange.fetch_ticker(sym)
    except Exception as e:
        if c and time.time() - c[0] < 120:                      # one failed call: use the last price we saw (at most 2 minutes old) instead of failing the whole valuation
            log(f"ticker {sym} failed, using last price ({int(time.time() - c[0])}s old): {str(e)[:60]}"); return c[1]
        raise
    _TK5[sym] = (time.time(), t); return t

def unrealised_net_pnl():
    """Today's mark-to-market change, with entry fees only for positions opened today."""
    total = 0.0; day_start = int(time.time() // 86400 * 86400)
    for p in get_positions():
        ticker = _tick5(p['symbol']); price = ticker.get('bid') or ticker.get('last')
        if not price or float(price) <= 0: raise ValueError(f"Live liquidation price unavailable for {p['symbol']}")
        price = float(price); qty = float(p['quantity'] or 0)
        opened = int(p.get('opened_at') or 0)
        if opened >= day_start:
            baseline = float(p['entry_price']); entry_fee = float(p.get('entry_fee_usdt') or 0)
        else:
            mark_key = f"daily_mark:{today()}:{p['symbol']}"
            mark = kv_get(mark_key)
            if mark is None:
                kv_set(mark_key, price); mark = price
            baseline = float(mark); entry_fee = 0.0
        gross = (price - baseline) * qty
        exit_fee = _estimated_fee(p['symbol'], price * qty)
        total += gross - entry_fee - exit_fee
    return total

def daily_realised_net(p, exit_price, filled, entry_fee_alloc, exit_fee):
    """Convert lifetime trade PnL to today's PnL for the daily loss guard."""
    day_start = int(time.time() // 86400 * 86400)
    if int(p.get('opened_at') or 0) >= day_start:
        return (float(exit_price) - float(p['entry_price'])) * float(filled) - float(entry_fee_alloc) - float(exit_fee)
    key = f"daily_mark:{today()}:{p['symbol']}"
    mark = kv_get(key)
    if mark is None:
        mark = float(exit_price); kv_set(key, mark)
    return (float(exit_price) - float(mark)) * float(filled) - float(exit_fee)

def daily_loss_allowed():
    d = daily_row(); start = float(d.get('start_equity') or 0)
    if start <= 0:
        if not STATE.get('daily_equity_alert'):
            STATE['daily_equity_alert'] = True
            try: kv_set("daily_equity_alert", "1")
            except Exception as _e: _swallow(_e)
            cause = STATE.get("equity_error") or "account balance or market price unavailable"
            send_alert(f"⚠️ Daily loss protection: starting equity is unavailable; new buys are blocked. Cause: {str(cause)[:160]}", layer="alert")
        return False
    lock_key = "daily_loss_lock:" + today()
    if kv_get(lock_key): return False
    try: combined = float(d['pnl']) + unrealised_net_pnl()
    except Exception as e:
        log(f"daily drawdown valuation failed: {e}")
        if not STATE.get('daily_valuation_alert'):
            STATE['daily_valuation_alert'] = True
            send_alert("⚠️ Daily loss protection cannot value open positions; new buys are blocked until valuation recovers.", layer="alert")
        return False
    limit = start * DAILY_LOSS_LIMIT_PCT / 100
    if combined > -limit: STATE.pop("dll_first", None)
    elif HARD_STOP_ON_DAILY_LOSS and time.time() - STATE.setdefault("dll_first", time.time()) < 20:
        return False                       # first sight of the breach: buys are blocked now, but selling everything waits for a second reading 20 s later, so one bad price cannot trigger it
    if combined <= -limit:
        kv_set(lock_key, "1")
        if STATE.get('daily_loss_alert_day') != today():
            STATE['daily_loss_alert_day'] = today()
            send_alert(f"🛑 DAILY LOSS LIMIT reached: realised + unrealised net PnL ${combined:+.2f} (limit −${limit:.2f}). New buys locked until tomorrow." + (" HARD STOP: selling all open positions now." if HARD_STOP_ON_DAILY_LOSS else " Open positions remain managed."), layer="alert")
        if HARD_STOP_ON_DAILY_LOSS:
            threading.Thread(target=hard_stop_all, daemon=True).start()
        return False
    return True

def hard_stop_all():
    """Daily loss limit reached: market-sell every tracked position (stop orders are cancelled by market_sell)."""
    try:
        for p in get_positions():
            try: exit_position(p, 0, "HARD STOP (daily loss limit)")
            except Exception as e:
                log(f"hard stop {p.get('symbol')}: {e}")
                send_alert(f"⚠️ HARD STOP could not sell {p.get('symbol')}: {str(e)[:120]}. Position stays tracked with its stop.", layer="alert")
        left = len(get_positions())
        send_alert("🛑 HARD STOP finished." + (f" {left} position(s) could not be sold." if left else " All positions closed."), layer="alert")
    except Exception as e: log(f"hard_stop_all: {e}")

def trading_allowed():
    return False if (BOT_PAUSED or STATE.get("breaker") or (not PAPER["on"] and STATE.get("live_stop_gate"))) else daily_loss_allowed()

# ---------------- INDICATORS ----------------
def rsi_wilder(closes, n=14):
    if len(closes) < n + 1: return None
    ch = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    ag = sum(max(0, x) for x in ch[:n]) / n; al = sum(max(0, -x) for x in ch[:n]) / n
    for x in ch[n:]:
        ag = (ag * (n - 1) + max(0, x)) / n; al = (al * (n - 1) + max(0, -x)) / n
    return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)

def _ema(vals, n):
    if len(vals) < n: return None
    k = 2 / (n + 1); e = sum(vals[:n]) / n
    for v in vals[n:]: e = v * k + e * (1 - k)
    return e

def _closed_ohlcv(ohlcv, timeframe):
    """Return only fully completed exchange candles; never build signals from a forming candle."""
    if not ohlcv: return []
    try:
        seconds = float(exchange.parse_timeframe(timeframe))
    except Exception:
        seconds = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}.get(timeframe)
    if not seconds or seconds <= 0: return list(ohlcv[:-1])
    cutoff = int(time.time() * 1000)
    closed = []
    for candle in ohlcv:
        try:
            if candle and len(candle) >= 6 and int(candle[0]) + int(seconds * 1000) <= cutoff:
                closed.append(candle)
        except (TypeError, ValueError, IndexError):
            continue
    return closed

def _atr(ohlcv, n=14):
    if len(ohlcv) < n + 1: return None
    trs = [max(ohlcv[i][2]-ohlcv[i][3], abs(ohlcv[i][2]-ohlcv[i-1][4]), abs(ohlcv[i][3]-ohlcv[i-1][4])) for i in range(1, len(ohlcv))]
    return sum(trs[-n:]) / n if trs else None

def _adx(ohlcv, n=14):
    if len(ohlcv) < 2 * n + 1: return None
    trs, pdm, ndm = [], [], []
    for i in range(1, len(ohlcv)):
        h, l, pc = ohlcv[i][2], ohlcv[i][3], ohlcv[i-1][4]
        ph, pl = ohlcv[i-1][2], ohlcv[i-1][3]
        up, dn = h - ph, pl - l
        pdm.append(up if up > dn and up > 0 else 0)
        ndm.append(dn if dn > up and dn > 0 else 0)
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    def _ws(x):
        s = sum(x[:n]); out = [s]
        for v in x[n:]: s = s - s / n + v; out.append(s)
        return out
    a, p, nm = _ws(trs), _ws(pdm), _ws(ndm)
    dxs = []
    for i in range(len(a)):
        if a[i] == 0: continue
        pdi, ndi = 100 * p[i] / a[i], 100 * nm[i] / a[i]
        if pdi + ndi == 0: continue
        dxs.append(100 * abs(pdi - ndi) / (pdi + ndi))
    return sum(dxs[-n:]) / n if len(dxs) >= n else None

def _obv_slope(ohlcv, n=10):
    if len(ohlcv) < n + 1: return None
    obv, obvs = 0, []
    for i in range(1, len(ohlcv)):
        c, pc, v = ohlcv[i][4], ohlcv[i-1][4], ohlcv[i][5]
        obv += v if c > pc else (-v if c < pc else 0)
        obvs.append(obv)
    if len(obvs) < n: return None
    xs, ys = list(range(n)), obvs[-n:]
    mx, my = sum(xs) / n, sum(ys) / n
    num = sum((xs[i] - mx) * (ys[i] - my) for i in range(n))
    den = sum((xs[i] - mx) ** 2 for i in range(n))
    return num / den if den else 0

def check_setup(sym):
    try:
        closes = [x[4] for x in _closed_ohlcv(exchange.fetch_ohlcv(sym, '1h', limit=60), '1h')]
        if len(closes) < 20: return False, None, None
        price = closes[-1]; ma5 = sum(closes[-5:]) / 5; ma10 = sum(closes[-10:]) / 10
        rsi = rsi_wilder(closes); ext = (price / ma10 - 1) * 100
        ok = price > ma5 > ma10 and rsi is not None and RSI_MIN <= rsi <= RSI_MAX and ext <= MAX_EXTENSION_PCT
        return ok, rsi, ext
    except Exception as e:
        log(f"setup err {sym}: {e}"); return False, None, None

BTC_FILTER_CONFIRM_SECONDS = max(60, _eint("BTC_FILTER_CONFIRM_SECONDS", "180"))

def btc_ok():
    try:
        closes = [x[4] for x in _closed_ohlcv(exchange.fetch_ohlcv('BTC/USDT', '1h', limit=60), '1h')]
        if len(closes) < 2: raise RuntimeError("insufficient BTC candles")
        rsi = rsi_wilder(closes); drop = (closes[-1] / closes[-2] - 1) * 100
        STATE["btc_error_since"] = None
        candidate_ok = rsi is not None and rsi >= BTC_RSI_MIN and drop > -BTC_DROP_1H_PCT
        prev_blocked = STATE.get("btc_blocked")
        current_ok = (not bool(prev_blocked)) if prev_blocked is not None else candidate_ok
        if prev_blocked is None:
            STATE["btc_blocked"] = not candidate_ok
            STATE["btc_candidate"] = None; STATE["btc_candidate_since"] = 0
        elif candidate_ok == current_ok:
            STATE["btc_candidate"] = None; STATE["btc_candidate_since"] = 0
        else:
            if STATE.get("btc_candidate") != candidate_ok:
                STATE["btc_candidate"] = candidate_ok; STATE["btc_candidate_since"] = time.time()
            elif time.time() - float(STATE.get("btc_candidate_since") or time.time()) >= BTC_FILTER_CONFIRM_SECONDS:
                STATE["btc_blocked"] = not candidate_ok
                STATE["btc_candidate"] = None; STATE["btc_candidate_since"] = 0
                send_alert(f"BTC filter {'CLEARED' if candidate_ok else 'ON'} after {BTC_FILTER_CONFIRM_SECONDS // 60} min confirmation.")
        STATE["btc"] = (rsi, drop)
        return not bool(STATE.get("btc_blocked"))
    except Exception as e:
        note_error("btc", e)
        now = time.time()
        if STATE.get("btc_error_since") is None:
            STATE["btc_error_since"] = now
            if STATE.get("btc_blocked") is None:
                STATE["btc_blocked"] = True
                send_alert("BTC data unavailable; pullback buying blocked until data returns.")
        elif now - float(STATE.get("btc_error_since") or now) >= BTC_FILTER_CONFIRM_SECONDS and STATE.get("btc_blocked") is not True:
            STATE["btc_blocked"] = True
            send_alert(f"BTC data unavailable for {BTC_FILTER_CONFIRM_SECONDS//60} min; pullback filter is now ON.")
        STATE["btc_candidate"] = None; STATE["btc_candidate_since"] = 0
        STATE["btc"] = None
        return False

BUY_AI_NAME = "📈 Buy advice · GPT-OSS"
BUY_AI_MODELS = [m.strip() for m in os.getenv("BUY_AI_MODELS", "openai/gpt-oss-120b,openai/gpt-oss-20b").split(",") if m.strip()]   # Groq replaced llama-3.3-70b-versatile (shut down 16 Aug 2026) with these

def _api_error(r):
    """HTTP status plus the provider's own error message, e.g. 'HTTP 404: The model ... does not exist'."""
    try: msg = (r.json().get("error") or {}).get("message") or ""
    except Exception: msg = ""
    return f"HTTP {r.status_code}" + (f": {str(msg).strip()[:110]}" if msg else "")

def _buy_primary(prompt, timeout=20):
    """The primary buy AI: Groq GPT-OSS (its second model is tried only if the first fails)."""
    last = RuntimeError("no Groq key") if not GROQ_KEY else None
    for model in (_current_models("buy") if GROQ_KEY else []):
        t0 = time.time()
        try:
            r = requests.post("https://api.groq.com/openai/v1/chat/completions", headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
                              json={"model": model, "messages": [{"role": "user", "content": prompt}], "temperature": 0.2}, timeout=timeout)
            note_limits(BUY_AI_NAME, r)
            if not r.ok: raise RuntimeError(_api_error(r))
            text = (r.json()["choices"][0]["message"]["content"] or "").strip()
            if not text: raise RuntimeError("empty reply")
            ai_note(BUY_AI_NAME, True, (time.time() - t0) * 1000); return text
        except Exception as e: last = e
    ai_note(BUY_AI_NAME, False, err=last); raise last

def _note_served(name):
    prev = (STATE.get("buy_served") or (None, 0))[0]; STATE["buy_served"] = (name, time.time())
    if prev and prev != name:
        send_alert(f"✅ Buy advice is back on {name}." if name == BUY_AI_NAME else f"🔁 Buy advice switched to {name} (the primary AI is down). Buying continues.", layer="alert")

def _buy_fallback(prompt):
    """Primary down: any other working AI serves the buy advice. Healthy ones first; ones that just failed repeatedly are skipped unless nothing else is left."""
    now = time.time(); rank = {"🟢": 0, "🟡": 1, "🔴": 2, "⚪": 3}
    def dead(n):
        d = (STATE.get("ai") or {}).get(n) or {}
        return throttled(n) or (d.get("streak", 0) >= 3 and now - d.get("last_err_t", 0) < 300)
    voices = sorted(chat_voices(), key=lambda v: rank.get(ai_state(v[0])[0], 2))
    for name, fn in ([v for v in voices if not dead(v[0])] or voices):
        t0 = time.time()
        try:
            text = fn([{"role": "user", "content": prompt}])
            if not text: raise RuntimeError("empty reply")
            ai_note(name, True, (time.time() - t0) * 1000); _note_served(name); return text
        except Exception as e: ai_note(name, False, err=e)
    return None

def buy_ai(prompt, timeout=20):
    """ONE AI is active at a time. Primary = Groq GPT-OSS; if it is down, Qwen / Gemini / GPT-OSS(chat) take over automatically.
    Only when EVERY AI is down does buy advice fail (and the bot then safely skips the buy)."""
    if throttled(BUY_AI_NAME):                                    # primary is resting near its limit: a backup serves first
        text = _buy_fallback(prompt)
        if text: return text
    try:
        text = _buy_primary(prompt, timeout); _note_served(BUY_AI_NAME); return text
    except Exception as primary_err:
        text = _buy_fallback(prompt)
        if text: return text
        raise primary_err

# ---------------- BUY AI (one active AI, smart brief, learns from losses) ----------------
def _json_obj(text):
    m = re.search(r"\{.*\}", text or "", re.S)
    try: return json.loads(m.group(0)) if m else None
    except Exception: return None

def performance_brief():
    try:
        c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM trades ORDER BY ts DESC LIMIT 40")]; c.close()
    except Exception: return "no trade history"
    if not rows: return "no closed trades yet"
    w = [r['pnl'] for r in rows if r['pnl'] > 0]; l = [r['pnl'] for r in rows if r['pnl'] <= 0]
    last = "; ".join(f"{r['symbol'].split('/')[0]} {r['pnl']:+.2f} ({r['reason']})" for r in rows[:6])
    return (f"last {len(rows)} trades: win rate {len(w)/len(rows)*100:.0f}%, avg win ${(sum(w)/len(w)) if w else 0:.2f}, avg loss ${(sum(l)/len(l)) if l else 0:.2f}, net ${sum(r['pnl'] for r in rows):+.2f}. Latest: {last}")

def lessons_brief():
    try: ls = json.loads(kv_get("lessons", "[]") or "[]")
    except Exception: ls = []
    return " | ".join(ls[-6:]) if ls else "none yet"

def coin_brief(sym, t=None, extra=""):
    """Everything an analyst wants before buying: structure, momentum, volatility, BTC, account, own track record."""
    L = []
    try:
        t = t or exchange.fetch_ticker(sym)
        o1, src1, ts1 = _market_candles_with_fallback(sym, "1h", 60, 21)
        o4, src4, ts4 = _market_candles_with_fallback(sym, "4h", 30, 16)
        if len(o1) < 21: raise ValueError("validated 1h candles unavailable from Bitget and fallback exchanges")
        cl = [c[4] for c in o1]; price = float(t.get("last") or cl[-1])
        ma = lambda n: sum(cl[-n:]) / n if len(cl) >= n else None
        r1 = rsi_wilder(cl); r4 = rsi_wilder([c[4] for c in o4]) if len(o4) >= 16 else None
        atr = _atr(o1, 14); vols = [c[5] for c in o1]
        v_ratio = (sum(vols[-3:]) / 3) / (sum(vols[-27:-3]) / 24) if len(vols) >= 27 and sum(vols[-27:-3]) > 0 else None
        hi24 = max(c[2] for c in o1[-24:]); lo12 = min(c[3] for c in o1[-12:]); chg4 = (cl[-1] / cl[-5] - 1) * 100 if len(cl) >= 5 else None
        bid, ask = t.get('bid'), t.get('ask'); sp = (ask - bid) / ask * 100 if bid and ask else None
        L.append(f"{sym} price {price:.6g} | 24H {t.get('percentage') or 0:+.1f}% | vol ${(t.get('quoteVolume') or 0)/1e6:.1f}M" + (f" | spread {sp:.2f}%" if sp is not None else ""))
        L.append(f"RSI 1h {r1:.0f}" + (f", 4h {r4:.0f}" if r4 is not None else ", 4h RSI unavailable after fallback checks") + (f" | ATR {atr/price*100:.2f}% of price" if atr else "") + (f" | 4h move {chg4:+.1f}%" if chg4 is not None else ""))
        L.append(f"Validated candle sources: 1h {src1} @ {ts1 or 'timestamp unavailable'}; 4h {src4} @ {ts4 or 'timestamp unavailable'}")
        if ma(5) and ma(10): L.append(f"MA5 {ma(5):.6g} MA10 {ma(10):.6g}" + (f" MA20 {ma(20):.6g}" if ma(20) else "") + f" | price vs MA10 {(price/ma(10)-1)*100:+.2f}% | " + ("uptrend stack" if price > ma(5) > ma(10) else "no clean stack"))
        if hi24 > 0 and lo12 > 0: L.append(f"24h high {hi24:.6g} ({(price/hi24-1)*100:+.1f}% away) | 12h swing low {lo12:.6g} ({(price/lo12-1)*100:+.1f}% above)" + (f" | recent volume x{v_ratio:.1f} of 24h avg" if v_ratio else ""))
    except Exception as e: L.append(f"{sym}: market data partly unavailable ({str(e)[:50]})")
    bt = STATE.get("btc")
    L.append("BTC " + (f"RSI {bt[0]:.0f}, 1h {bt[1]:+.1f}%, filter {'BLOCKING' if STATE.get('btc_blocked') else 'ok'}" if bt else "no data"))
    try:
        d = daily_row(); L.append(f"ACCOUNT open {len(get_positions())}/{MAX_OPEN_POSITIONS}, today PnL ${d['pnl']:+.2f}, stop {STOP_LOSS_PCT}%, risk {RISK_PER_TRADE_PCT}%/trade")
    except Exception as _e: _swallow(_e)
    if extra: L.append(extra)
    L.append("BOT TRACK RECORD " + performance_brief()); L.append("LESSONS FROM PAST LOSSES " + lessons_brief())
    return "\n".join(L)

def _decide(kind, sym, brief):
    """The ONE buy AI answers; BUY needs confidence >= BUY_MIN_CONF and risk not HIGH. Any failure = SKIP (safe)."""
    prompt = ("You are the sole trade-approval AI of a small long-only spot crypto bot (no leverage). Decide if the bot should BUY now. "
              "Think like a disciplined risk manager: check trend structure, whether volume confirms, distance from support and resistance, volatility versus the stop, BTC backdrop, "
              "and especially the LESSONS and track record below - do not repeat a past mistake. Use ONLY the data given; if key data is missing, lower your confidence. "
              "Reply with ONLY JSON: {\"decision\":\"BUY|SKIP\",\"confidence\":0-100,\"risk\":\"LOW|MED|HIGH\",\"reason\":\"max 25 words citing numbers\"}\n\n"
              f"SETUP TYPE: {kind}\n{brief}")
    try:
        text = buy_ai(prompt, 25)
        d = _json_obj(text)
        if d:
            dec = "BUY" if str(d.get("decision", "")).upper().startswith("BUY") else "SKIP"
            try: conf = max(0, min(100, int(float(d.get("confidence", 50)))))
            except Exception: conf = 50
            risk = str(d.get("risk", "MED")).upper(); reason = str(d.get("reason", "")).strip()[:160] or "no reason"
        else:                                                         # old plain format still accepted
            m = re.search(r'DECISION:\s*\**\s*(BUY|SKIP)', text.upper()); dec = m.group(1) if m else "SKIP"
            conf = BUY_MIN_CONF; risk = "MED"; reason = text.split("REASON:")[-1].strip()[:160] if "REASON:" in text.upper() else "No reason"
        final = "BUY" if (dec == "BUY" and conf >= BUY_MIN_CONF and risk != "HIGH") else "SKIP"
        why = f"{reason} (conf {conf}, risk {risk})" + ("" if final == dec else f" - below {BUY_MIN_CONF} conf or high risk")
        v = STATE.setdefault("votes", []); v.append((time.time(), sym, final, why[:200])); del v[:-10]
        if final == "BUY":
            try: kv_set(f"brief:{sym}", brief[:1500])
            except Exception as _e: _swallow(_e)
        return final, why
    except Exception as e:
        log(f"AI ERR: {e}"); return "SKIP", "AI unavailable"

def _count_ai(kind, res):
    f = STATE.setdefault("funnel_ai", {}); 
    if f.get("day") != today(): f.clear(); f["day"] = today()
    k = f"{kind}_{'buy' if res[0] == 'BUY' else 'skip'}"; f[k] = f.get(k, 0) + 1
    if res[0] != "BUY": f.setdefault("why", {})[kind] = str(res[1])[:90]
    return res

def ask_ai(symbol, change, volume, rsi, t=None):
    if not (GROQ_KEY or GEMINI_KEY): return "SKIP", "No AI key available; automatic buying is blocked"
    brief = coin_brief(symbol, t, f"Pullback setup: the bot's gates passed (24H {MIN_24H}-{MAX_24H}%, RSI {RSI_MIN:.0f}-{RSI_MAX:.0f}, price>MA5>MA10, extension<={MAX_EXTENSION_PCT}%). Independently verify the RSI; above {RSI_MAX - 3:.0f} means SKIP.")
    return _count_ai("pb", _decide("pullback (buy the dip inside an uptrend)", symbol, brief))

def ask_ai_momentum(symbol, change, volume, rsi_1h, rsi_4h, score, risk, rs=None):
    if not (GROQ_KEY or GEMINI_KEY): return "SKIP", "No AI key available; automatic buying is blocked"
    brief = coin_brief(symbol, None, f"Momentum setup: score {score}/100, fake-pump risk {risk}/100" + (f", outperforming BTC by {rs:+.1f}% over {MOMENTUM_RS_LOOKBACK_H}h" if rs is not None else "")
                       + ". Passed trend, volume and RSI filters (1h<=63, 4h<=65). Decide if the momentum is real and likely to continue, or a late-stage pump.")
    return _count_ai("mo", _decide("momentum breakout (ride a strong trend)", symbol, brief))

def _lesson_bg(sym, entry, px, pnl, reason):
    """After a loss the same buy AI writes ONE reusable rule; it is fed into every later decision."""
    try:
        prior = kv_get(f"brief:{sym}", "(no entry brief saved)")
        text = buy_ai("You write post-mortems for a spot crypto bot. Reply with ONE sentence (max 25 words): the specific, reusable rule or warning that would have avoided this loss. No fluff.\n\n"
                      f"Trade {sym}: entry {entry:.6g}, exit {px:.6g}, PnL ${pnl:+.2f}, closed by: {reason}.\nWhat the AI saw at entry:\n{prior}", 25)
        out = (text or "").strip().replace("\n", " ")[:220]
        if out:
            ls = json.loads(kv_get("lessons", "[]") or "[]"); ls.append(f"{sym.split('/')[0]}: {out}"); kv_set("lessons", json.dumps(ls[-10:], ensure_ascii=False))
    except Exception as e: log(f"lesson err {e}")

# ---------------- ORDERS ----------------
def cancel_orders(sym):
    for trig in (False, True):
        try:
            for o in exchange.fetch_open_orders(sym, params={'trigger': True} if trig else {}):
                try: exchange.cancel_order(o['id'], sym, {'trigger': True} if trig else {})
                except Exception as e: log(f"cancel err {sym}: {e}")
        except Exception as _e: _swallow(_e)

def place_stop(sym, qty, price):
    try:
        qty = float(exchange.amount_to_precision(sym, qty)); price = float(exchange.price_to_precision(sym, price))
        if qty <= 0: return None
        o = exchange.create_order(sym, 'market', 'sell', qty, None, {'triggerPrice': price}); return o.get('id')
    except Exception as e:
        log(f"stop err {sym}: {e}"); return None

def fill_info(o, sym, fallback_qty=0.0):
    """Resolve actual average fill price and filled quantity; never substitute a live ticker for execution data."""
    px, filled = o.get('average') or o.get('price'), o.get('filled')
    if (not px or not filled) and o.get('id'):
        try:
            time.sleep(1); o2 = exchange.fetch_order(o['id'], sym)
            if o2:
                px = o2.get('average') or o2.get('price') or px
                filled = o2.get('filled') or filled
                o.update(o2)
        except Exception as e: log(f"fill lookup {sym}: {e}")
    if (not px or not filled) and o.get('id'):
        try:
            trades = exchange.fetch_my_trades(sym, since=int(time.time() * 1000) - 300000, limit=100) or []
            matched = [t for t in trades if str(t.get('order') or (t.get('info') or {}).get('orderId') or '') == str(o['id'])]
            amount = sum(float(t.get('amount') or 0) for t in matched)
            cost = sum(float(t.get('cost') or (float(t.get('amount') or 0) * float(t.get('price') or 0))) for t in matched)
            if amount > 0 and cost > 0:
                filled = amount; px = cost / amount
                trade_fees = [t.get('fee') for t in matched if t.get('fee')]
                if trade_fees: o['fees'] = trade_fees
                o['filled'], o['average'] = filled, px
        except Exception as e: log(f"trade fill lookup {sym}: {e}")
    # Never estimate an execution from ticker price or wallet balance. An ambiguous order
    # remains unaccounted until exchange order/trade history confirms its actual fill.
    if not px or not filled or float(px) <= 0 or float(filled) <= 0:
        raise RuntimeError(f"Actual fill price/quantity unavailable for {sym}; order not safely accounted")
    fee = 0.0; coin = sym.split('/')[0]
    for f in ([o.get('fee')] if o.get('fee') else []) + list(o.get('fees') or []):
        if f and f.get('currency') == coin: fee += float(f.get('cost') or 0)
    return float(px), float(filled), fee

def order_fee_usdt(order, sym, price, filled, with_meta=False):
    """Return actual reported order fees in USDT, or a conservative taker-fee estimate if absent."""
    try:
        if order.get('id'):
            fresh = exchange.fetch_order(order['id'], sym)
            if fresh:
                prior_fees = list(order.get('fees') or [])
                prior_fee = order.get('fee')
                order = {**order, **fresh}
                if not order.get('fees') and prior_fees: order['fees'] = prior_fees
                if not order.get('fee') and prior_fee: order['fee'] = prior_fee
    except Exception as _e: _swallow(_e)
    fees = ([order.get('fee')] if order.get('fee') else []) + list(order.get('fees') or [])
    total = 0.0; found = False; base, quote = sym.split('/')[:2]
    for fee in fees:
        if not fee or fee.get('cost') is None: continue
        cost = float(fee.get('cost') or 0); currency = str(fee.get('currency') or '').upper()
        if cost <= 0: continue
        if currency == 'USDT': value = cost
        elif currency == quote: value = cost
        elif currency == base: value = cost * float(price)
        else:
            fsym = f"{currency}/USDT"
            try: value = cost * float(exchange.fetch_ticker(fsym)['last']) if fsym in exchange.markets else 0.0
            except Exception: value = 0.0
        if value > 0: total += value; found = True
    if found: return (total, False) if with_meta else total
    estimate = _estimated_fee(sym, float(price) * float(filled))
    log(f"fee not returned by exchange for {sym}; using estimated taker fee ${estimate:.6f}")
    return (estimate, True) if with_meta else estimate

def market_sell(sym, qty, with_fee=False, with_meta=False):
    """Sell first while the existing exchange stop remains live; cancel/resize it only after a confirmed fill."""
    with EXEC_LOCK:
        coin = sym.split('/')[0]
        free = float(exchange.fetch_balance()['free'].get(coin, 0) or 0)
        q = float(exchange.amount_to_precision(sym, min(qty, free)))
        if q <= 0:
            return (None, 0.0, 0.0, True) if (with_fee and with_meta) else ((None, 0.0, 0.0) if with_fee else (None, 0.0))
        # If order placement/fill lookup fails, the original exchange-side protection is untouched.
        o = exchange.create_market_sell_order(sym, q)
        # A wallet decrement cannot prove the executed price or exact fill. Keep the existing
        # exchange stop and tracked position until Bitget reports the actual order/trade fill.
        px, filled, _ = fill_info(o, sym, 0.0)
        if not px or not filled or float(px) <= 0 or float(filled) <= 0:
            raise RuntimeError(f"{sym} market sell was submitted but its actual fill price/quantity is unverified; existing stop and tracked position are retained for reconciliation")
        # The old stop may now cover more than the remaining wallet balance. Remove only after the sale is real.
        cancel_orders(sym)
        fee, estimated = order_fee_usdt(o, sym, px, filled, with_meta=True) if with_fee else (0.0, False)
        return (px, filled, fee, estimated) if (with_fee and with_meta) else ((px, filled, fee) if with_fee else (px, filled))

def portfolio_exposure_usdt():
    """Current marked value of tracked open positions; fail closed if any position cannot be valued."""
    total = 0.0
    for p in get_positions():
        sym = p["symbol"]
        try:
            t = exchange.fetch_ticker(sym) or {}
            px = float(t.get("bid") or t.get("last") or 0)
            qty = float(p.get("quantity") or 0)
            if px <= 0 or qty < 0: return None
            total += px * qty
        except Exception as e:
            log(f"exposure valuation failed {sym}: {e}")
            return None
    return total

def _available_new_exposure(eq):
    exposure = portfolio_exposure_usdt()
    if exposure is None or eq <= 0: return 0.0
    cap = eq * MAX_PORTFOLIO_EXPOSURE_PCT / 100
    return max(0.0, cap - exposure)

def portfolio_downside_risk_usdt():
    """Marked downside to each tracked exchange stop; fail closed if any mark is unavailable."""
    total = 0.0
    for pos in get_positions():
        try:
            entry = float(pos.get("entry_price") or 0); qty = float(pos.get("quantity") or 0); stop = float(pos.get("stop_loss") or 0)
            if entry <= 0 or qty <= 0 or stop <= 0: return None
            if stop < entry: total += (entry - stop) * qty
        except Exception:
            return None
    return total

def _portfolio_risk_room(eq):
    if eq <= 0: return 0.0
    current = portfolio_downside_risk_usdt()
    if current is None: return 0.0
    return max(0.0, eq * MAX_PORTFOLIO_DOWNSIDE_RISK_PCT / 100.0 - current)

def risk_position_budget(eq, free, stop_pct, risk_pct=RISK_PER_TRADE_PCT):
    """Quote-currency position budget for a fixed account-risk percentage.

    Position notional = (equity * risk%) / stop-distance%. This makes the
    planned loss at the stop approximately risk_pct of equity before fees,
    slippage and gaps. The notional is additionally capped by per-trade size,
    free USDT and remaining portfolio exposure.
    """
    try:
        eq, free, stop_pct, risk_pct = map(float, (eq, free, stop_pct, risk_pct))
        free = _usable_free(free)      # money pending for a buy-back is not available
        if not all(math.isfinite(x) for x in (eq, free, stop_pct, risk_pct)) or eq <= 0 or free <= 0 or stop_pct <= 0 or risk_pct <= 0:
            return 0.0
        risk_cash = min(eq * risk_pct / 100.0, _portfolio_risk_room(eq))
        target = risk_cash / (stop_pct / 100.0)
        cap = eq * MAX_TRADE_PCT_OF_EQUITY / 100.0
        exposure_room = _available_new_exposure(eq)
        budget = min(target, cap, free, exposure_room)
        if not math.isfinite(budget) or budget < MIN_ORDER_USDT:
            return 0.0
        return round(budget, 2)
    except Exception as e:
        log(f"risk sizing failed closed: {str(e)[:100]}")
        return 0.0

def bot_reserve_room(free_usdt):
    """Remaining share of the USDT reserve the bot may allocate to its own positions.

    The bot may use up to 100% of the USDT reserve. Strategy qualification,
    profit/risk gates, per-trade risk, portfolio downside and exposure limits
    remain independently enforced. Owner-directed manual positions are excluded.
    """
    try:
        free = float(free_usdt)
        if not math.isfinite(free) or free < 0: return 0.0
        free = _usable_free(free)      # pending buy-back money is not reserve
        bot_exposure = 0.0
        for pos in get_positions():
            if str(pos.get("kind") or "manual").lower() in ("manual", "adopted"):
                continue
            sym = pos.get("symbol")
            qty = float(pos.get("quantity") or 0)
            if not sym or qty <= 0: continue
            ticker = exchange.fetch_ticker(sym) or {}
            mark = float(ticker.get("bid") or ticker.get("last") or 0)
            if mark <= 0: return 0.0
            bot_exposure += qty * mark
        reserve = free + bot_exposure
        total_cap = reserve * BOT_RESERVE_ALLOCATION_PCT / 100.0
        return max(0.0, min(free, total_cap - bot_exposure))
    except Exception as e:
        log(f"bot reserve allocation failed closed: {str(e)[:100]}")
        return 0.0


def manual_reserve_room(free_usdt):
    """Spendable USDT for manual buys, capped at 20% of total USDT reserve.

    The cap counts existing manual/adopted holdings as part of the owner's allocation;
    bot-managed holdings remain in the total-reserve denominator. Pending buybacks and
    the persistent protected-cash floor remain unavailable unless explicitly released.
    Any valuation failure closes manual buying rather than guessing.
    """
    try:
        raw_free = float(free_usdt)
        if not math.isfinite(raw_free) or raw_free < 0: return 0.0
        spendable = _usable_free(raw_free, manual=True)
        total_exposure = manual_exposure = 0.0
        for pos in get_positions():
            sym = pos.get("symbol")
            qty = float(pos.get("quantity") or 0)
            if not sym or qty <= 0: continue
            ticker = exchange.fetch_ticker(sym) or {}
            mark = float(ticker.get("bid") or ticker.get("last") or 0)
            if not math.isfinite(mark) or mark <= 0: return 0.0
            value = qty * mark
            total_exposure += value
            if str(pos.get("kind") or "manual").lower() in ("manual", "adopted"):
                manual_exposure += value
        # Use the unadjusted wallet free balance in the denominator so the protected
        # cash floor does not accidentally shrink the agreed 20%-of-reserve allowance.
        reserve = raw_free + total_exposure
        cap = reserve * MANUAL_RESERVE_ALLOCATION_PCT / 100.0
        return max(0.0, min(spendable, cap - manual_exposure))
    except Exception as e:
        log(f"manual reserve allocation failed closed: {str(e)[:100]}")
        return 0.0


def _clear_price_technical_caches():
    """Clear price/technical data only; preserve settings, positions and coin filters."""
    for name in ("_VC", "_ENTRY_TIMING_CACHE", "_MA_LAST", "_ADV", "_TF4"):
        try: globals()[name].clear()
        except Exception as _e: _swallow(_e)
    try: _TICKS["t"] = 0; _TICKS["d"] = {}
    except Exception as _e: _swallow(_e)
    try: _CAT["t"] = 0.0
    except Exception as _e: _swallow(_e)
    for key in ("mk", "mk_stats", "momentum", "monitor", "gate_rows", "best"):
        STATE.pop(key, None)
    try: _SNAP["t"] = 0
    except Exception as _e: _swallow(_e)
    # Rebuild through the existing classifier; stock and top-token safeguards are retained.
    try: token_universe(True)
    except Exception as e: log(f"price/technical refresh: {str(e)[:100]}")
    log("price and technical caches refreshed")

def manual_data_reset():
    """V82 Settings > Data Reset: price and technical caches only. Positions, trades, exclusions, settings and the 24 h cycle clock are untouched."""
    _clear_price_technical_caches()
    log("manual data reset: price/technical caches cleared")

def price_technical_reset_status():
    try:
        started = float(kv_get("price_tech_reset_started", 0) or 0)
        if not started: return "Daily price/technical reset: NOT STARTED"
        now = time.time()
        next_due = started + (int(max(0, now - started) // 86400) + 1) * 86400
        left = max(0, int(next_due - now))
        return f"Daily price/technical reset: ACTIVE · next in {left//3600}h {(left%3600)//60}m"
    except Exception: return "Daily price/technical reset: status unavailable"

def start_price_technical_reset():
    """Refresh now and repeat every 24 hours from this exact initiation time."""
    now = time.time()
    kv_set("price_tech_reset_started", now); kv_set("price_tech_reset_last", now)
    kv_set("price_tech_reset_enabled", "1")
    _clear_price_technical_caches()
    send_alert("Daily price and technical reset started. It runs now, then every 24 hours from this time. Phone settings, trading settings, positions and coin-exclusion safeguards are unchanged.", layer="alert")
    return price_technical_reset_status()

def _price_technical_reset_loop():
    time.sleep(5)
    while True:
        try:
            if kv_get("price_tech_reset_enabled", "0") == "1":
                started = float(kv_get("price_tech_reset_started", 0) or 0)
                last = float(kv_get("price_tech_reset_last", 0) or started)
                now = time.time()
                elapsed_days = int(max(0, now - started) // 86400) if started else 0
                last_day = int(max(0, last - started) // 86400) if started else 0
                if started and elapsed_days > last_day:
                    _clear_price_technical_caches()
                    # Record the scheduled 24-hour slot, not completion time, so the reset never drifts.
                    kv_set("price_tech_reset_last", started + elapsed_days * 86400)
                    send_alert("Daily price and technical refresh completed on its 24-hour schedule.", layer="alert")
        except Exception as e: log(f"scheduled price/technical reset: {str(e)[:100]}")
        threading.Event().wait(60)

def ensure_day_reset():
    """Calendar-day equity baseline reset only; price/technical refresh uses its own 24-hour clock."""
    day = today()
    if kv_get("day_reset") == day: return False
    first = kv_get("day_reset") in (None, "")
    try: d = daily_row(); eq = float(d.get("start_equity") or 0) or equity()
    except Exception: eq = 0.0
    if eq <= 0: return False
    kv_set("day_reset", day)
    if not first:
        send_alert(f"NEW DAY: portfolio equity baseline refreshed to ${eq:,.2f}. New entries reserve half of the 0.5% cycle-risk budget for the one permitted DCA.", layer="alert")
    log(f"daily equity baseline reset {day}: portfolio {eq:.2f}; risk sizing remains percentage-based")
    return True

def _day_loop():
    time.sleep(40)
    while True:
        try: ensure_day_reset()
        except Exception as e: log(f"day reset failed: {str(e)[:100]}")
        try:
            if STRATEGY_COUNCIL and kv_get("day_reset") == today() and not plan_today() and time.time() - STATE.get("plan_try", 0) > 900: build_plan()
        except Exception as e: log(f"strategy vote failed: {str(e)[:100]}")
        threading.Event().wait(60)

def position_size():
    """Initial entry uses half the 0.5% cycle risk, reserving the other half for one DCA."""
    eq = equity()
    if eq <= 0: return 0.0
    try: free = float(exchange.fetch_balance()['free'].get('USDT', 0) or 0)
    except Exception as e: log(f"risk sizing balance unavailable: {e}"); return 0.0
    budget = risk_position_budget(eq, free, STOP_LOSS_PCT, INITIAL_ENTRY_RISK_PCT)
    if budget < MIN_ORDER_USDT: return 0.0
    spend = math.floor(budget * 100) / 100  # cent precision; no coarse $5 quantisation that distorts risk sizing
    return round(spend, 2) if spend >= MIN_ORDER_USDT else 0.0

def position_size_momentum(sl_pct, btc_down=False):
    """ATR-stop-aware initial sizing; half-cycle risk, further reduced when BTC safety is active."""
    eq = equity()
    if eq <= 0: return 0.0
    try: free = float(exchange.fetch_balance()['free'].get('USDT', 0) or 0)
    except Exception as e: log(f"momentum sizing balance unavailable: {e}"); return 0.0
    risk_pct = min(MOMENTUM_RISK_PCT_BTC_DOWN, INITIAL_ENTRY_RISK_PCT) if (btc_down and MOMENTUM_BTC_DOWN_SAFETY) else INITIAL_ENTRY_RISK_PCT
    return risk_position_budget(eq, free, sl_pct, risk_pct)

# ---------------- COINS THE BOT'S API CANNOT BUY ----------------
UNTRADABLE_DAYS = 7
class UntradableError(RuntimeError): pass

def _unified_only_error(e):
    t = str(e); return "40084" in t or "Unified Account API" in t        # Bitget: Classic account, coin needs the Unified Account API

def untradable_map():
    try: m = json.loads(kv_get("untradable", "{}") or "{}")
    except Exception: m = {}
    now = time.time(); return {k: v for k, v in m.items() if now - float(v) < UNTRADABLE_DAYS * 86400}

# ---------------- TOP-500 TOKEN UNIVERSE (no tokenized stocks / ETFs / metals) ----------------
# Bitget lists tokenized US stocks and ETFs on spot (Ondo "...ON", xStocks "...X", e.g. TSLAON, NVDAX). They are not crypto tokens: they follow stock hours and
# are skipped everywhere (queries, buy advice, scanners). Add more with the STOCK_TOKENS env var (comma separated, e.g. XYZON,ABCX).
_US_TICKERS = set("AAPL ABBV ABNB ABT ADBE AFRM AGG AMAT AMC AMD AMGN AMZN ARKK ARM ASML AVGO AXP BA BABA BAC BB BIDU BITO BLK BMY BND BRK BRKB C CAT CMCSA COF COIN COP COST CRCL CRM CRWD CSCO CVNA CVS CVX DASH DBC DDOG DE DIA DIS DKNG DOCU EEM EFA ETHE F FBTC FDX GBTC GDX GDXJ GE GILD GLD GM GME GOOG GOOGL GS HD HON HOOD HYG IAU IBIT IBM IEF INTC INTU ISRG ITOT IVV IWM JD JNJ JPM KLAC KO LCID LI LLY LMT LOW LQD LRCX LYFT MA MCD MDB META MMM MRK MRNA MS MSFT MSTR MSTU MU NET NFLX NIO NKE NOW NVDA ORCL OXY PANW PDD PEP PFE PG PINS PLTR PNC PTON PYPL QCOM QQQ RBLX REGN RIVN ROKU RTX SAP SBUX SCHW SHOP SLB SLV SMCI SMH SNAP SNOW SOFI SOXL SOXX SPOT SPXL SPXS SPY SQ SQQQ T TEAM TGT TLT TM TMO TMUS TQQQ TSLA TSM TWLO TXN U UBER UNG UNH UPS UPST USB USO UVXY V VEA VOO VRTX VTI VTV VUG VWO VXX VZ WDAY WFC WMT XLB XLC XLE XLF XLI XLK XLP XLRE XLU XLV XLY XOM XPEV ZM".split())
_TWO_LETTER_OK = {"KO", "GE", "GM", "HD", "PG", "BA", "MA", "MU"}
# More tickers seen as Bitget stock tokens (Bitget names them "R" + ticker, e.g. RNVDA, RMETA, RLLY, RSOXL).
_US_TICKERS |= set("ANET ANT AKAM APP ARKB CBRS CELH CHWY CLSK CMG COHR CRDO DELL DHR DUOL ELF ETHA FSLR FTNT GEV GLW HIMS HUBS IONQ IREN JOBY KKR LULU MARA MOD MRVL NBIS NEE NVO OKLO ONON ORCL RDDT RKLB SGOV SNDK SOXS SOXL ULTA VEEV VIST WULF XYZ ABBV ADI AMT BX CCJ CEG DHI GEHC IBKR LEN MPWR NEM NOC PH SHW SYK TT URA VRT WDC STX SLV GLD USO TLT TIP BIPC BAM BEPC BN BIP BEP".split())
_R_SINGLE = {"S", "F", "T", "V", "C", "U"}
_REAL_R_COINS = set("RAVE ROBO RAIN RARE RENDER RAY RUNE RVN RLC RIF RPL RSR REN REQ REEF RARE RAD RDNT RENDER RONIN ROSE RSS3 RBN RACA RATS RAI RARI RNDR RDO RLY RLUSD RWA RAIN RIVER RESOLV RED REZ RFC ROAM ROOT RPK RUNE RYO RLS".split())
STOCK_EXTRA = {c.strip().upper() for c in os.getenv("STOCK_TOKENS", "").split(",") if c.strip()}
TOP_TOKENS = _eint("TOP_TOKENS", "0")          # 0 = every Bitget spot USDT token that passes the rules (no top-N cut)
QUERY_SCAN = _eint("QUERY_SCAN", "300")      # typed market queries check candles for at most this many coins (highest volume first)
TOKEN_MIN_VOL = _efloat("TOKEN_MIN_VOL", "100000")

_STOCK_KNOWN = set("CRCLON MUON NVDAON IBITON SPYON QQQON GOOGLON SLVON TSLAON INTCON IVVON SNDKON TLTON MSTRON IEFAON MSFTON IAUON AGGON AAPLON ORCLON ITOTON AMDON TIPON EFAON IEMGON IWFON COINON EEMON PDDON TSMON METAON AMZNON MRVLON QCOMON OXYON IWNON TQQQON LLYON LMTON HOODON KOON ARMON USOON BABAON IWMON SGOVON PFEON AVGOON IJHON ONDSON CVXON MCDON ASMLON NVOON PGON CSCOON WMTON PLTRON EWYON JPMON PBRON PEPON SBUXON COPXON NOWON BLKON TMON BIDUON VON IBMON EQIXON LINON SMCION PANWON HIMSON RKLBON GEON BAON UNHON COSTON VRTON SQQQON ABNBON GSON ABTON MAON BMNRON NKEON JDON WFCON NFLXON IRENON CRMON NBISON ACNON INCEON FLQLON PYPLON CMGON FUTUON MARAON DISON".split())
_STOCK_CG = ("ondo-tokenized-assets", "xstocks-ecosystem", "tokenized-stock", "tokenized-exchange-traded-funds-etfs", "robinhood-chain-stocks-ecosystem")
STOCK_ALLOW = {c.strip().upper() for c in os.getenv("STOCK_ALLOW", "").split(",") if c.strip()}      # real crypto tokens wrongly caught as stocks
_STOCK_LIVE = {"s": None, "t": 0.0}

def _stock_live():
    """Symbols CoinGecko files under tokenized stocks / ETFs (refreshed in the background every 12 h, remembered across restarts)."""
    if _STOCK_LIVE["s"] is None:
        try:
            j = json.loads(kv_get("stock_tokens", "{}") or "{}"); _STOCK_LIVE["s"] = set(j.get("s") or []); _STOCK_LIVE["t"] = float(j.get("t") or 0)
        except Exception: _STOCK_LIVE["s"] = set()
    return _STOCK_LIVE["s"]

_CG = {"until": 0.0}      # CoinGecko free API rate-limits (429): after one, every CoinGecko call waits

def cg_ready(): return time.time() >= _CG["until"]

def cg_hit(resp=None, minutes=15):
    """Call after a CoinGecko 429: honours Retry-After and blocks all CoinGecko calls for a while."""
    wait = minutes * 60
    try:
        if resp is not None and resp.headers.get("Retry-After"): wait = max(wait, int(float(resp.headers["Retry-After"])))
    except Exception as _e: _swallow(_e)
    _CG["until"] = time.time() + wait

def refresh_stock_tokens():
    """Pull the tokenized-stock lists from CoinGecko. Keeps the old list if CoinGecko fails."""
    if not cg_ready(): raise RuntimeError("CoinGecko rate limit, waiting")
    found = set()
    for cat in _STOCK_CG:
        for page in (1, 2, 3):
            r = requests.get("https://api.coingecko.com/api/v3/coins/markets", params={"vs_currency": "usd", "category": cat, "per_page": 250, "page": page, "sparkline": "false"}, timeout=15)
            if getattr(r, "status_code", 200) == 429: cg_hit(r); raise RuntimeError("CoinGecko 429, will retry later")
            r.raise_for_status(); rows = r.json()
            found |= {str(x.get("symbol", "")).upper() for x in rows if x.get("symbol")}
            time.sleep(10)
            if len(rows) < 250: break
    if len(found) < 20: raise RuntimeError(f"CoinGecko returned only {len(found)} stock tokens")
    _STOCK_LIVE["s"] = found | _stock_live(); _STOCK_LIVE["t"] = time.time()
    kv_set("stock_tokens", json.dumps({"t": _STOCK_LIVE["t"], "s": sorted(_STOCK_LIVE["s"])}))
    return len(found)

_US_LIVE = {"s": None, "t": 0.0}
def _us_live():
    """Every ticker listed on US exchanges (NASDAQ + NYSE/Arca/Cboe: shares AND ETFs), from the official NASDAQ symbol directory. Kept across restarts."""
    if _US_LIVE["s"] is None:
        try:
            j = json.loads(kv_get("us_tickers", "{}") or "{}"); _US_LIVE["s"] = set(j.get("s") or []); _US_LIVE["t"] = float(j.get("t") or 0)
        except Exception: _US_LIVE["s"] = set()
    return _US_LIVE["s"]

def refresh_us_tickers():
    found = set()
    for url in ("https://www.nasdaqtrader.com/dynamic/symdir/nasdaqlisted.txt", "https://www.nasdaqtrader.com/dynamic/symdir/otherlisted.txt"):
        r = requests.get(url, timeout=25); r.raise_for_status()
        for ln in r.text.splitlines()[1:]:
            sym = ln.split("|")[0].strip().upper()
            if sym and sym.isalpha() and len(sym) <= 5: found.add(sym)
    if len(found) < 2000: raise RuntimeError(f"US ticker list too small ({len(found)})")
    _US_LIVE["s"] = found; _US_LIVE["t"] = time.time()
    kv_set("us_tickers", json.dumps({"t": _US_LIVE["t"], "s": sorted(found)}))
    return len(found)

_KVS = {}
def _kv_set_of(key):
    """A saved set (e.g. /allow list), cached 20 s so classifying thousands of coins does not hit the database each time."""
    c = _KVS.get(key)
    if c and time.time() - c[0] < 20: return c[1]
    try: v = set(json.loads(kv_get(key, "[]") or "[]"))
    except Exception: v = set()
    _KVS[key] = (time.time(), v); return v

def _stock_loop():
    time.sleep(20)
    while True:
        try:
            _us_live()
            if time.time() - _US_LIVE["t"] > 24 * 3600: log(f"US ticker list refreshed: {refresh_us_tickers()} symbols")
        except Exception as e: log(f"US ticker list postponed: {str(e)[:100]}")
        try:
            if time.time() - _CUR["t"] > 6 * 3600: log(f"coin network list refreshed: {refresh_currencies()} coins without any chain")
        except Exception as e: log(f"coin network list postponed: {str(e)[:100]}")
        try:
            _stock_live()
            if time.time() - _STOCK_LIVE["t"] > 12 * 3600: log(f"stock-token list refreshed: {refresh_stock_tokens()} symbols")
        except Exception as e: log(f"stock-token refresh postponed: {str(e)[:100]}")
        time.sleep(300 if not _us_live() else 3600)          # list still empty: try again in 5 minutes, not 1 hour

# Stock tokens follow the US market, so on Saturday and Sunday their price barely moves. The bot learns this itself from the coin's own candles
# and marks such coins as stocks, without any list and without you typing /block. /allow COIN still overrides it.
_CUR = {"t": 0.0, "nochain": set(), "n": 0}
def refresh_currencies():
    """Bitget's coin list with on-chain networks. Real crypto tokens can be deposited / withdrawn on a chain; Bitget's R-prefixed stock tokens have none.
    Trusted only when most coins show networks (otherwise the answer is ignored)."""
    cur = exchange.fetch_currencies() or {}
    withnet = [k for k, v in cur.items() if (v or {}).get("networks")]
    if len(withnet) < 200: raise RuntimeError(f"coin network list looks incomplete ({len(withnet)} coins with networks)")
    _CUR["nochain"] = {k for k, v in cur.items() if not (v or {}).get("networks")}; _CUR["n"] = len(withnet); _CUR["t"] = time.time()
    return len(_CUR["nochain"])

def why_text(coin):
    b = re.sub(r"[^A-Z0-9]", "", str(coin).upper().replace("/USDT", ""))
    L = [f"🔎 WHY {b}", "━━━━━━━━━━", f"Treated as: {'STOCK (skipped)' if is_stock_token(b) else 'real token (allowed)'}"]
    L.append(f"/allow list: {b in _kv_set_of('stock_allow')} · /block list: {b in _kv_set_of('stock_block')} · found by the bot itself: {b in _kv_set_of('stock_auto')}")
    L.append(f"Built-in stock names: {b in _STOCK_KNOWN or b in STOCK_EXTRA} · CoinGecko stock list: {b in _stock_live()} ({len(_stock_live())} names)")
    if b[:1] == "R": L.append(f"US ticker rule: {b[1:]} in US list: {b[1:] in _stock_tickers()} ({len(_us_live())} live symbols) · protected real R-coin: {b in _REAL_R_COINS}")
    L.append(f"Bitget raw name has lowercase r (rXXXX): {b in _rlower()} · {len(_rlower())} such coins")
    L.append("Blockchain: " + ("list not loaded" if not _CUR["t"] else ("NO chain" if b in _CUR["nochain"] else "has a chain or unknown")))
    f = _FLAT.get(b); L.append("Weekend price check: " + ("not checked yet" if not f else ("flat on weekends" if f[1] else "moves on weekends")))
    try:
        m = exchange.markets.get(f"{b}/USDT") or {}; info = m.get("info") or {}
        L.append("Bitget market info: " + ", ".join(f"{k}={str(v)[:14]}" for k, v in list(info.items())[:14]))
    except Exception as _e: _swallow(_e)
    return "\n".join(L)

_FLAT = {}
def weekend_flat(sym):
    """True when at least 85% of the coin's weekend 1h candles moved less than 0.07% (needs 24+ weekend candles). None = cannot tell."""
    o = exchange.fetch_ohlcv(sym, '1h', limit=200)
    wk = [c for c in o if c and c[2] is not None and c[3] is not None and c[4] and time.gmtime(c[0] / 1000).tm_wday >= 5]
    if len(wk) < 24: return None
    flat = sum(1 for c in wk if (float(c[2]) - float(c[3])) / float(c[4]) < 0.0007)
    return flat / len(wk) >= 0.85

def _flat_loop():
    time.sleep(90)
    try: _FLAT.update(json.loads(kv_get("flat_cache", "{}") or "{}"))
    except Exception as _e: _swallow(_e)
    while True:
        todo = []
        try:
            _L.ctx = "scan"
            now = time.time(); rows = sorted(token_universe() or [], key=lambda r: -r[2])
            todo = [r[0] for r in rows if now - (_FLAT.get(r[0]) or [0])[0] > 3 * 86400][:15]
            for b in todo:
                if b in _kv_set_of("stock_allow") or b in STOCK_ALLOW: _FLAT[b] = [now, 0]; continue
                try: r = weekend_flat(f"{b}/USDT")
                except Exception: r = None
                _FLAT[b] = [now, 1 if r else 0]
                if r:
                    cur = set(json.loads(kv_get("stock_auto", "[]") or "[]")); cur.add(b); kv_set("stock_auto", json.dumps(sorted(cur))); _KVS.pop("stock_auto", None)
                    log(f"auto-detected stock-like token {b} (flat on weekends)")
                time.sleep(0.4)
            if todo: kv_set("flat_cache", json.dumps(_FLAT))
        except Exception as e: log(f"stock detector: {str(e)[:100]}")
        finally: _L.ctx = None
        time.sleep(60 if todo else 600)

def _stock_tickers():
    """US tickers: the built-in list plus tickers derived from the CoinGecko / built-in stock-token names (NVDAON -> NVDA)."""
    try:
        live = _stock_live(); us = _us_live(); key = (len(live), len(us))
        if _TICK_CACHE.get("k") != key:
            d = set()
            for n in set(live) | _STOCK_KNOWN:
                for suf in ("ON", "X"):
                    if n.endswith(suf) and len(n) - len(suf) >= 2: d.add(n[:-len(suf)])
            _TICK_CACHE.update(k=key, s=_US_TICKERS | d | us)
        return _TICK_CACHE["s"]
    except Exception: return _US_TICKERS
_TICK_CACHE = {}

_RLOW = {"n": -1, "s": set()}
def _rlower():
    """Bitget writes its stock tokens with a lowercase r in the raw coin name (baseCoin = 'rUTZ'); ccxt shows them as RUTZ. Read straight from the market data, no list needed."""
    try:
        mk = exchange.markets; n = len(mk)
        if _RLOW["n"] != n:
            _RLOW["s"] = {str((v.get("info") or {}).get("baseCoin") or "").upper() for v in mk.values() if re.fullmatch(r"r[A-Z0-9]{1,14}", str((v.get("info") or {}).get("baseCoin") or ""))}
            _RLOW["n"] = n
    except Exception as _e: _swallow(_e)
    return _RLOW["s"]

def is_stock_token(base):
    """Tokenized US stocks / ETFs (Ondo '...ON', xStocks '...X'). They are not crypto tokens and are skipped everywhere."""
    b = str(base).upper()
    if b in STOCK_ALLOW or b in _kv_set_of("stock_allow"): return False       # /allow COIN frees a real crypto token that was caught by mistake
    if b in _rlower(): return True                   # raw name 'rXXXX' = Bitget stock token
    if b in STOCK_EXTRA or b in _STOCK_KNOWN or b in _kv_set_of("stock_block") or b in _kv_set_of("stock_auto"): return True      # /block COIN marks a stock the bot missed
    try:
        if b in _stock_live(): return True
    except Exception as _e: _swallow(_e)
    if len(b) >= 3 and b[0] == "R" and b not in _REAL_R_COINS and b in _CUR["nochain"]: return True     # R-prefixed and no blockchain at all = Bitget stock token
    if len(b) >= 2 and b[0] == "R" and b not in _REAL_R_COINS:
        p = b[1:]
        if p in _R_SINGLE or (p in _stock_tickers() and (len(p) >= 3 or p in _TWO_LETTER_OK)): return True
    for suf in ("ON", "X"):
        if b.endswith(suf):
            p = b[:-len(suf)]
            if p in _US_TICKERS and (len(p) >= 3 or (suf == "ON" and p in _TWO_LETTER_OK)): return True
    return False

def is_untradable(sym): return sym in untradable_map()

def mark_untradable(sym):
    m = untradable_map(); m[sym] = time.time(); kv_set("untradable", json.dumps(m))

def _spent(o, spend):
    """Report the owner's total trade allocation, including the fee allowance."""
    try: return max(0.0, float(spend))
    except Exception: return 0.0

def _trade_allocation_key():
    """Persistent count of successful buys for the current bot day."""
    return "successful_buys:" + today()

LONG_TERM_RESERVE_PCT = 30.0

def capital_reserve_snapshot(balance=None):
    """Reserve 30% of free live USDT for Long Term; keep it unavailable to Normal buys."""
    try:
        bal = balance if isinstance(balance, dict) else REAL.fetch_balance()
        free = max(0.0, float(((bal.get("free") or {}).get("USDT", 0)) or 0))
        exposure = portfolio_exposure_usdt()
        if exposure is None: return None
        funded = long_term_reserve_balance()
        capital = free + max(0.0, float(exposure)) + funded
        target = round(capital * LONG_TERM_RESERVE_PCT / 100.0, 8)
        shortfall = max(0.0, target - funded)
        return {"free_usdt": free, "capital_usdt": capital, "long_term_target": target,
                "long_term_funded": funded, "long_term_shortfall": shortfall,
                "normal_available": max(0.0, free - shortfall),
                "reserve_pct": LONG_TERM_RESERVE_PCT}
    except Exception as e:
        log(f"capital reserve snapshot unavailable: {str(e)[:120]}")
        return None

def default_trade_budget(free_usdt, risk_cap, allocation_cap):
    """Allocate the full amount permitted by wallet, risk and reserve caps; 5 USDT gross is the automatic minimum."""
    try:
        free = max(0.0, float(free_usdt))
        cap = max(0.0, min(float(risk_cap), float(allocation_cap), free))
        amount = math.floor(cap * 100) / 100
        return amount if amount >= MIN_TRADE_USDT else 0.0
    except Exception as e:
        log(f"default trade allocation failed closed: {str(e)[:100]}")
        return 0.0

def _record_successful_buy():
    try:
        key = _trade_allocation_key()
        kv_set(key, int(kv_get(key, 0) or 0) + 1)
    except Exception as e:
        log(f"buy allocation counter could not be saved: {str(e)[:100]}")

def automatic_buy_guard(sym, route):
    """Final shared fail-closed check for every bot-initiated buy; owner-directed buys do not use this gate."""
    allowed_routes = {"pullback", "momentum", "strategy", "new_token", "auto_dca", "rotation"}
    if route not in allowed_routes:
        raise ValueError(f"Automatic BUY blocked: unknown execution route '{route}'")
    if not trading_allowed():
        raise RuntimeError("Automatic BUY blocked: trading is paused, circuit breaker/daily-loss lock is active, or risk valuation is unavailable")
    if STATE.get("live_stop_gate"):
        raise RuntimeError("Automatic BUY blocked: a tracked position has no verified exchange stop")
    if not market_is_active_spot_usdt(sym):
        raise ValueError(f"Automatic BUY blocked: {sym} is not a confirmed active Bitget spot/USDT market")
    bot_health, _, _ = health_scores()
    if bot_health < ENTRY_HEALTH_FLOOR:
        raise RuntimeError(f"Automatic BUY blocked: bot health {bot_health}/100 is below {ENTRY_HEALTH_FLOOR}/100")
    positions = get_positions()
    if route == "auto_dca":
        pos = next((p for p in positions if p.get("symbol") == sym), None)
        if not pos or int(pos.get("dca_done") or 0):
            raise RuntimeError("Automatic DCA blocked: position is missing or its one DCA has already been used")
        if stop_open(sym, float(pos.get("quantity") or 0), float(pos.get("stop_loss") or 0)) is not True:
            raise RuntimeError("Automatic DCA blocked: existing exchange protective stop is not verified")
    else:
        if any(p.get("symbol") == sym for p in positions):
            raise RuntimeError(f"Automatic BUY blocked: {sym} is already held")
        if len(positions) >= MAX_OPEN_POSITIONS:
            raise RuntimeError(f"Automatic BUY blocked: maximum open positions reached ({MAX_OPEN_POSITIONS})")
        if route == "new_token":
            listing = (_nt_load().get(sym.split("/")[0]) or {})
            ticker = exchange.fetch_ticker(sym) or {}
            failures = newtok_gate(sym.split("/")[0], ticker, listing)
            if failures:
                raise RuntimeError("Automatic new-token BUY blocked on final listing recheck: " + "; ".join(failures[:4]))
        else:
            ready, reason = qualification_gate(sym, route + "-gateway-final")
            if not ready:
                raise RuntimeError(f"Automatic BUY blocked by final six-stage qualification: {reason[:180]}")
    return True


def place_market_buy(sym, spend, minimum_gross=None, automatic_route=None):
    """Single buy gateway; live orders are capped at 10% aggregate open-position exposure."""
    base = sym.split("/")[0]
    if automatic_route is not None:
        automatic_buy_guard(sym, automatic_route)
    if not market_is_active_spot_usdt(sym):
        raise ValueError(f"{sym} is not confirmed as an active Bitget spot/USDT crypto market; buy blocked")
    if base in EXCLUDE_COINS or is_stock_token(base):
        raise ValueError(f"{sym} is excluded from crypto trading")
    if is_untradable(sym): raise UntradableError(f"{base} can't be bought through the bot's API (Bitget refused it earlier, code 40084). Buy it in the Bitget app. The bot skips it for {UNTRADABLE_DAYS} days.")
    requested_allocation = float(spend)
    if not math.isfinite(requested_allocation) or requested_allocation <= 0:
        raise ValueError("Buy allocation must be a positive finite USDT amount")
    with EXEC_LOCK:
        total_allocation = requested_allocation
        if not PAPER["on"]:
            if not LIVE_TRADING_ENABLED: raise RuntimeError("live execution is disabled by the deployment flag")
            if STATE.get("live_stop_gate"): raise RuntimeError("live buy blocked: at least one tracked position has no verified exchange stop")
            bal = exchange.fetch_balance()
            wallet_free = float((bal.get("free") or {}).get("USDT", 0) or 0)
            reserve = capital_reserve_snapshot(bal)
            if reserve is None: raise RuntimeError("live buy blocked: the protected Long Term reserve could not be verified")
            free = float(reserve["normal_available"])
            exposure = portfolio_exposure_usdt()
            if exposure is None: raise RuntimeError("live buy blocked: current tracked-position exposure could not be verified")
            available_capital = free + exposure
            room = max(0.0, min(free, available_capital * LIVE_BUY_CAP_PCT / 100.0 - exposure))
            total_allocation = min(total_allocation, math.floor(room * 100) / 100)
            if total_allocation < MIN_ORDER_USDT:
                raise ValueError(f"10% Normal-mode live allocation limit reached or insufficient USDT after protecting {LONG_TERM_RESERVE_PCT:.0f}% for Long Term (wallet free ${wallet_free:.2f}, protected ${reserve['long_term_target']:.2f}, Normal available ${free:.2f}, open tracked exposure ${exposure:.2f}, remaining room ${room:.2f})")
        if minimum_gross is not None and total_allocation + 1e-9 < float(minimum_gross):
            raise ValueError(f"Automatic BUY blocked: fee-inclusive gross allocation ${total_allocation:.2f} is below the ${float(minimum_gross):.2f} minimum after risk/exposure checks")
        quote = math.floor(total_allocation / (1 + _fee_rate(sym)) * 100) / 100
        if quote < MIN_ORDER_USDT:
            raise ValueError(f"Total allocation ${total_allocation:.2f} is too small to cover the Bitget minimum order ${MIN_ORDER_USDT:.2f} plus fees")
        try:
            o = exchange.create_market_buy_order(sym, quote, {'createMarketBuyOrderRequiresPrice': False})
            try: o["_quote"] = quote
            except Exception as _e: _swallow(_e)
            _record_successful_buy()
            if total_allocation + 1e-9 < requested_allocation:
                send_alert(f"⚠️ LIVE BUY SIZE CAPPED: requested ${requested_allocation:.2f}; submitted within remaining 10% aggregate room (${total_allocation:.2f}).", layer="alert")
            return o
        except Exception as e:
            if _unified_only_error(e):
                mark_untradable(sym)
                raise UntradableError(f"{base} can't be bought through the bot's API: Bitget says your Classic account can't use the Unified Account API this coin needs (code 40084). Buy it in the Bitget app. The bot will skip it for {UNTRADABLE_DAYS} days.") from e
            raise

def open_trade(sym, chg, rsi, reason, rebuy=False):
    try: _pre_candles = exchange.fetch_ohlcv(sym, "1h", limit=55) or []      # public data: read before the order lock so buttons never wait for it
    except Exception: _pre_candles = None
    qready,qreason=qualification_gate(sym,"pullback-rebuy" if rebuy else "pullback")
    if not qready:
        _scan_note("pb_entry", f"{sym} awaiting six-stage qualification: {qreason[:120]}")
        return False
    with EXEC_LOCK:
        # Final execution-time checks: revalidate qualification and all strategy permissions.
        qready,qreason=qualification_gate(sym,"pullback-final")
        if not qready:
            _scan_note("pb_entry", f"blocked {sym}: qualification not current ({qreason[:100]})")
            return False
        if not regime_allows("pullback") or not plan_allows("pullback"):
            _scan_note("pb_entry", f"blocked {sym}: market/strategy permission changed")
            return False
        if any(p["symbol"] == sym for p in get_positions()):
            log(f"duplicate buy blocked for already tracked position {sym}"); return False
        if not trading_allowed() or len(get_positions()) >= MAX_OPEN_POSITIONS: return False
        bot_health, _, _ = health_scores()
        if bot_health < ENTRY_HEALTH_FLOOR: return False
        timing = entry_timing(sym, force=True)
        if timing.get("label") == "LATE":
            _scan_note("pb_entry", f"blocked {sym}: late entry ({timing.get('reason', 'overextended')})")
            return False
        # Structure-aware stop: beyond normal hourly volatility and recent swing support; size follows the real stop distance.
        closed = _closed_ohlcv(_pre_candles if _pre_candles is not None else (exchange.fetch_ohlcv(sym, "1h", limit=55) or []), "1h")
        atr = _atr(closed, 14) if len(closed) >= 25 else None
        ref_price = float((exchange.fetch_ticker(sym) or {}).get("last") or 0)
        if not atr or atr <= 0 or ref_price <= 0:
            _scan_note("pb_entry", f"blocked {sym}: ATR/support data unavailable")
            return False
        support = min(float(x[3]) for x in closed[-20:])
        structure_stop = min(ref_price - 1.5 * atr, support - 0.25 * atr, ref_price * (1 - DCA_MIN_STOP_PCT / 100.0))
        sl_pct = (ref_price - structure_stop) / ref_price * 100
        if not (0.6 <= sl_pct <= 8.0):
            _scan_note("pb_entry", f"blocked {sym}: structure stop {sl_pct:.1f}% outside 0.6-8% risk range")
            return False
        try: free = float(exchange.fetch_balance().get("free", {}).get("USDT", 0) or 0)
        except Exception as e: log(f"pullback sizing balance unavailable: {e}"); return False
        risk_budget = risk_position_budget(equity(), free, sl_pct, INITIAL_ENTRY_RISK_PCT)
        spend = default_trade_budget(free, risk_budget, bot_reserve_room(free))
        if rebuy:
            _cap = _rebuy_pending_for(sym)
            if _cap is not None: spend = math.floor(min(spend, _cap) * 100) / 100      # never more than the money that came out of the stop-loss
        if spend < MIN_TRADE_USDT: log("Automatic BUY blocked: risk sizing leaves less than the $5.00 fee-inclusive minimum"); return False
        try: o = place_market_buy(sym, spend, minimum_gross=MIN_TRADE_USDT, automatic_route="pullback")
        except UntradableError as e: send_alert(f"🚫 SKIPPED {sym}: {e}", layer="alert"); return False
        px, filled, fee = fill_info(o, sym, spend / exchange.fetch_ticker(sym)['last'])
        qty = max(0.0, filled - fee)
        if qty <= 0: raise RuntimeError(f"Buy fill for {sym} returned no net base quantity")
        entry_fee_usdt, fee_estimated = order_fee_usdt(o, sym, px, filled, with_meta=True)
        sl = px * (1 - sl_pct / 100)
        add_position(sym, px, qty, sl, kind="pullback", entry_fee_usdt=entry_fee_usdt, entry_fee_estimated=fee_estimated)
        sid = bool(ensure_stop(next((p for p in get_positions() if p["symbol"] == sym), {"symbol": sym, "quantity": qty, "stop_loss": sl})))
        send_alert(f"🟢 PULLBACK BUY: {sym}\nSpent ${_spent(o, spend):.2f} (fee included) @ {px:.6g}\n24H {chg:+.1f}% | RSI {rsi:.0f}\nStop {sl:.6g} ({'✅' if sid else '⚠️'}) | Trail {TRAIL_PCT:g}% from the highest price\n🧠 {reason}", layer="alert")
        return True

# ---------------- VERIFIED EXCHANGE STOP
# ---------------- VERIFIED EXCHANGE STOP ----------------
def _stop_price(o):
    info = o.get('info') or {}
    for v in (o.get('triggerPrice'), o.get('stopPrice'), info.get('triggerPrice'), info.get('trigger_price'), info.get('planPrice'), info.get('triggerPx')):
        try:
            if v is not None and float(v) > 0: return float(v)
        except (TypeError, ValueError): pass
    return None

def _stop_amount(o):
    info = o.get('info') or {}
    for v in (o.get('amount'), info.get('size'), info.get('quantity'), info.get('qty'), info.get('baseVolume')):
        try:
            if v is not None and float(v) > 0: return float(v)
        except (TypeError, ValueError): pass
    return None

def _stop_matches(o, sym, qty, price):
    if str(o.get('side') or '').lower() != 'sell': return False
    status = str(o.get('status') or 'open').lower()
    if status not in ('open', 'new', 'pending', ''): return False
    actual_qty, actual_price = _stop_amount(o), _stop_price(o)
    if actual_qty is None or actual_price is None: return False
    try:
        expected_qty = float(exchange.amount_to_precision(sym, qty))
        expected_price = float(exchange.price_to_precision(sym, price))
        qty_tol = max(1e-12, abs(expected_qty) * 1e-8)
        price_tol = max(1e-12, abs(expected_price) * 1e-8)
        return abs(actual_qty - expected_qty) <= qty_tol and abs(actual_price - expected_price) <= price_tol
    except Exception: return False

def stop_open(sym, qty, price):
    """True only when exactly one open sell trigger matches BOTH the intended amount and trigger price."""
    try:
        orders = [o for o in exchange.fetch_open_orders(sym, params={'trigger': True}) if str(o.get('side') or '').lower() == 'sell']
        matches = [o for o in orders if _stop_matches(o, sym, qty, price)]
        return len(orders) == 1 and len(matches) == 1
    except Exception as e: note_error("stop check", e); return None

def replace_stop_safely(sym, qty, price):
    """Serialise stop replacement with all other order-changing operations."""
    with EXEC_LOCK:
        return _replace_stop_safely_locked(sym, qty, price)

def _replace_stop_safely_locked(sym, qty, price):
    """Install and verify a replacement only when wallet quantity matches the bot-managed amount."""
    try:
        coin = str(sym).split("/")[0].split(":")[0].upper()
        requested_qty = float(qty)
        totals = exchange.fetch_balance().get("total")
        wallet_qty = float((totals or {}).get(coin, 0) or 0)
        if (not math.isfinite(requested_qty) or requested_qty <= 0 or
                not math.isfinite(wallet_qty) or wallet_qty < 0):
            raise ValueError("invalid wallet or requested quantity")
        tolerance = max(1e-12, requested_qty * QTY_DRIFT_PCT / 100.0)
        if abs(wallet_qty - requested_qty) > tolerance:
            _alert_throttled("stop-ownership:" + sym,
                f"🚨 STOP REPLACEMENT BLOCKED {sym}: wallet quantity {wallet_qty:.8g} does not match tracked bot quantity {requested_qty:.8g}; existing exchange orders will not be cancelled or resized. Resolve manual/adopted holdings first.", every=300)
            return False
    except Exception as e:
        log(f"stop replacement ownership check failed for {sym}: {str(e)[:120]}")
        _alert_throttled("stop-ownership-unreadable:" + sym,
            f"🚨 STOP REPLACEMENT BLOCKED {sym}: wallet quantity could not be verified; existing exchange orders remain untouched.", every=300)
        return False
    new_id = place_stop(sym, qty, price)
    if not new_id:
        return False
    try:
        orders = [o for o in exchange.fetch_open_orders(sym, params={"trigger": True})
                  if str(o.get("side") or "").lower() == "sell"]
        matches = [o for o in orders if _stop_matches(o, sym, qty, price)]
        if not matches:
            log(f"replacement stop {sym} was not visible after placement; preserving existing stops")
            return False
        # Keep one verified matching order; remove duplicates only after it is visible.
        keep_id = next((str(o.get("id")) for o in matches if o.get("id") is not None), None)
        if keep_id is None:
            log(f"replacement stop {sym} has no exchange order id; preserving existing stops")
            return False
        keep_ids = {keep_id}
        for o in orders:
            oid = str(o.get("id") or "")
            if oid and oid not in keep_ids:
                try: exchange.cancel_order(o["id"], sym, {"trigger": True})
                except Exception as e: log(f"old stop cancel after replacement {sym}: {e}")
        time.sleep(0.5)
        return bool(stop_open(sym, qty, price))
    except Exception as e:
        log(f"safe stop replacement {sym}: {e}")
        return False

def ensure_stop(p):
    with EXEC_LOCK:
        sym, qty, price = p['symbol'], float(p['quantity']), float(p['stop_loss'])
        if qty * price < 1.05: return None
        st = stop_open(sym, qty, price)
        if st is None or st: return st
        # Never remove the existing exchange protection until a replacement is visible and verified.
        for _ in range(3):
            if replace_stop_safely(sym, qty, price):
                send_alert(f"🛡 Stop re-placed and verified: {sym} @ {price:.6g} | qty {qty:.8g}", layer="alert")
                return True
            time.sleep(1)
        _alert_throttled("nostop:" + sym, f"⚠️ NO EXACT EXCHANGE STOP on {sym}! Expected {qty:.8g} @ {price:.8g}; previous protection was preserved where possible and bot-side monitoring remains active."); return False

def verify_stops():
    # ensure_stop serialises each individual exchange stop operation.
    return _verify_stops_locked()

def _verify_stops_locked():
    if time.time() - STATE["last_stop_check"] < 60: return
    STATE["last_stop_check"] = time.time()
    try: totals = exchange.fetch_balance().get('total', {})
    except Exception: totals = None
    failed = []
    for p in get_positions():
        try:
            if totals is not None and float(totals.get(p['symbol'].split('/')[0], 0) or 0) * float(p['entry_price']) < 1.0: continue
        except Exception as _e: _swallow(_e)
        try:
            if not ensure_stop(p): failed.append(p["symbol"])
        except Exception as e:
            failed.append(p["symbol"]); log(f"stop verification {p['symbol']}: {str(e)[:100]}")
    if not PAPER["on"]:
        STATE["live_stop_gate"] = bool(failed)
        if failed: _alert_throttled("live-stop-gate", "🚨 LIVE BUY LOCK: exchange stop not verified for " + ", ".join(failed[:8]) + ". New live buys remain blocked.", every=300)

# ---------------- MANAGE OPEN POSITIONS ----------------
# Aggregate spot balances cannot identify ownership; mismatches therefore pause automated exits.
def position_balance_consistent(p, totals):
    """Fail closed when the fungible wallet balance cannot be reconciled to this tracked position."""
    try:
        sym = str(p.get("symbol") or "")
        coin = sym.split("/")[0].split(":")[0].upper()
        tracked = float(p.get("quantity") or 0)
        held = float((totals or {}).get(coin, 0) or 0)
        if not math.isfinite(tracked) or not math.isfinite(held) or tracked <= 0 or held < 0:
            return False, held, "invalid tracked or wallet quantity"
        tolerance = max(1e-12, tracked * QTY_DRIFT_PCT / 100.0)
        if abs(held - tracked) > tolerance:
            return False, held, f"wallet {held:.10g} vs tracked {tracked:.10g} (>{QTY_DRIFT_PCT:g}% tolerance)"
        return True, held, ""
    except Exception as e:
        return False, 0.0, f"balance check failed: {str(e)[:100]}"

def exit_position(p, price, why, qty=None):
    with EXEC_LOCK:
        sym = p['symbol']; q = qty if qty else p['quantity']
        try:
            totals = exchange.fetch_balance().get("total")
        except Exception as e:
            send_alert(f"🚨 EXIT BLOCKED {sym}: wallet balance could not be verified; tracked position and existing stop remain unchanged. {str(e)[:100]}", layer="alert")
            return
        consistent, held, mismatch = position_balance_consistent(p, totals)
        if not consistent:
            send_alert(f"🚨 EXIT BLOCKED {sym}: ownership/balance mismatch; wallet {held:.8g}, tracked {float(p.get('quantity') or 0):.8g}. No market sell submitted; existing stop remains in place. {mismatch}", layer="alert")
            return
        px, filled, exit_fee, fee_estimated = market_sell(sym, q, with_fee=True, with_meta=True)
        if px is None or filled <= 0:
            send_alert(f"⚠️ SELL NOT CONFIRMED for {sym}; position remains tracked.", layer="alert"); return
        old_qty = float(p['quantity'] or 0)
        entry_fee_total = float(p.get('entry_fee_usdt') or 0)
        entry_fee_alloc = entry_fee_total * min(1.0, filled / old_qty) if old_qty > 0 else 0.0
        gross_pnl = (px - p['entry_price']) * filled
        pnl = gross_pnl - entry_fee_alloc - exit_fee
        record_pnl(daily_realised_net(p, px, filled, entry_fee_alloc, exit_fee))
        log_trade(sym, p['entry_price'], px, filled, pnl, why, gross_pnl, entry_fee_alloc, exit_fee, True, fee_estimated or bool(p.get('entry_fee_estimated')), p.get('kind'))
        if why.startswith("STOP"):
            kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600)
            _rebuy_note(sym, px, p['entry_price'], why, usdt=max(0.0, px * filled - exit_fee))
        if why.startswith(("STOP", "TRAILING")):
            try: watch_coin(sym, "STOPPED", f"Closed by {why}; tracking recovery", stopped=True)
            except Exception as e: log(f"watch stopped {sym}: {e}")
        remaining = max(0.0, old_qty - filled)
        if remaining > max(1e-12, old_qty * 1e-8):
            # Keep every non-zero residual in the ledger, even below the exchange's
            # minimum order value; dust is not proof that the position is closed.
            update_position(sym, quantity=remaining, entry_fee_usdt=max(0.0, entry_fee_total - entry_fee_alloc))
            refreshed = next((x for x in get_positions() if x["symbol"] == sym), None)
            if remaining * px >= 1.0:
                if refreshed and not ensure_stop(refreshed):
                    send_alert(f"🚨 PARTIAL EXIT {sym}: remaining quantity {remaining:.8g} has no verified exact exchange stop. Existing stop replacement was attempted; check Bitget immediately.", layer="alert")
            else:
                send_alert(f"⚠️ DUST RESIDUAL {sym}: {remaining:.8g} remains tracked (about {remaining * px:.4f} USDT), below the exchange stop/order minimum; it was not treated as closed or converted.", layer="alert")
        else:
            remove_position(sym, why)
            bgb_convert_sold_dust([sym])
        send_alert(f"{'🟢' if pnl >= 0 else '🔴'} *EXIT:* {why} {sym}\nSold @ {px:.6g} | Net PnL {pnl:+.2f} USDT (entry fee ${entry_fee_alloc:.4f}, exit fee ${exit_fee:.4f})", layer="alert")

def _alert_throttled(key, msg, every=1800):
    """Send a warning at most once per `every` seconds per key, so a repeating problem does not flood Telegram."""
    last = STATE.setdefault("alert_last", {})
    if time.time() - last.get(key, 0) < every: return False
    last[key] = time.time(); send_alert(msg, layer="alert"); return True

def _stop_cmp_price(sym, price):
    """The stop price as Bitget stores it (rounded to the market's precision)."""
    try: return float(exchange.price_to_precision(sym, price))
    except Exception: return float(price)

def closed_stop_fill(p):
    """Retrieve actual Bitget trigger-sell fill and fees; use a disclosed stop-price estimate only if history is unavailable."""
    sym = p['symbol']; candidates = []
    for method in ("fetch_closed_orders", "fetch_orders"):
        fn = getattr(exchange, method, None)
        if not fn: continue
        try:
            rows = fn(sym, since=int(p.get('opened_at') or 0) * 1000, limit=50, params={'trigger': True}) or []
            candidates.extend(rows)
            if rows: break
        except Exception as e: log(f"closed stop history {sym}: {e}")
    for o in reversed(candidates):
        if str(o.get('side') or '').lower() != 'sell' or str(o.get('status') or '').lower() not in ('closed', 'filled'):
            continue
        trigger_px = _stop_price(o)
        if trigger_px is None or abs(trigger_px - _stop_cmp_price(sym, p['stop_loss'])) > max(1e-12, trigger_px * 1e-3): continue
        qty = float(o.get('filled') or o.get('amount') or 0)
        px = float(o.get('average') or o.get('price') or 0)
        if qty <= 0 or px <= 0: continue
        fee, fee_estimated = order_fee_usdt(o, sym, px, qty, with_meta=True)
        return px, min(qty, float(p['quantity'])), fee, True, fee_estimated
    px = float(p['stop_loss']); qty = float(p['quantity'])
    fee = _estimated_fee(sym, px * qty)
    return px, qty, fee, False, True

def manage_positions():
    # Price reads and iteration must not monopolise the order lock; exits and stop changes lock locally.
    return _manage_positions_locked()

MAX_HOLD_HOURS = _efloat("MAX_HOLD_HOURS", "72")            # bot-managed positions older than this are sold (0 = off)
CRASH_GUARD_PCT = _efloat("CRASH_GUARD_PCT", "6")           # sell when price falls this % from its highest price of the last CRASH_WINDOW_MIN minutes (0 = off)
CRASH_WINDOW_MIN = _efloat("CRASH_WINDOW_MIN", "15")
NEW_CRASH_GUARD_PCT = _efloat("NEW_CRASH_GUARD_PCT", "0")      # same guard for new-listing positions (0 = off: their normal swings can exceed 6%; their own stop and trail protect them)
RSI_EXIT_LEVEL = _efloat("RSI_EXIT_LEVEL", "85")            # sell when the 1h RSI reaches this (0 = off)

def _safety_exit(p, sym, price):
    """Crash guard, max holding time and RSI exit. Only for bot-managed positions (never manual/adopted). Returns the exit reason or None."""
    now = time.time()
    h = STATE.setdefault("px_hist", {}).setdefault(sym, [])
    h.append((now, float(price))); cut = now - max(1.0, CRASH_WINDOW_MIN) * 60
    while h and h[0][0] < cut: h.pop(0)
    guard_pct = NEW_CRASH_GUARD_PCT if str(p.get("kind") or "").lower() == "new" else CRASH_GUARD_PCT
    if guard_pct > 0 and len(h) >= 2:
        hi = max(x[1] for x in h)
        if hi > 0 and price <= hi * (1 - guard_pct / 100): STATE["px_hist"].pop(sym, None); return f"CRASH GUARD (-{(1 - price / hi) * 100:.1f}% in {CRASH_WINDOW_MIN:g} min)"
    try: opened = float(p.get("opened_at") or 0)
    except Exception: opened = 0
    if MAX_HOLD_HOURS > 0 and opened > 0 and now - opened >= MAX_HOLD_HOURS * 3600: return f"MAX HOLD TIME ({MAX_HOLD_HOURS:g}h)"
    if RSI_EXIT_LEVEL > 0 and now - STATE.setdefault("rsi_chk", {}).get(sym, 0) >= 300:
        STATE["rsi_chk"][sym] = now
        try:
            rsi = entry_timing(sym, None).get("rsi")
            if rsi is not None and float(rsi) >= RSI_EXIT_LEVEL: return f"RSI EXIT (1h RSI {float(rsi):.0f})"
        except Exception as e: log(f"rsi exit check {sym}: {str(e)[:80]}")
    return None

def _manage_positions_locked():
    pos = get_positions()
    if not pos: return
    try: totals = exchange.fetch_balance().get('total', {})
    except Exception as e: log(f"balance err {e}"); totals = None
    for p in pos:
        sym = p['symbol']
        try:
            price = exchange.fetch_ticker(sym)['last']; coin = sym.split('/')[0]
            trail_pct = float(p.get('trail_pct') or (NEW_TRAIL_PCT if p.get('kind') == 'new' else TRAIL_PCT))  # honour each strategy's stored trail; legacy rows use defaults
            if not math.isfinite(trail_pct) or trail_pct <= 0: trail_pct = TRAIL_PCT

            wallet_qty = float(totals.get(coin, 0) or 0) if totals is not None else None
            if wallet_qty is None:
                _alert_throttled("balance-unreadable:" + sym,
                    f"🚨 POSITION MANAGEMENT PAUSED {sym}: wallet balance is unreadable; no market exit will be submitted and the existing exchange stop is left untouched.", every=300)
                continue
            if wallet_qty > 0:
                consistent, _, mismatch = position_balance_consistent(p, totals)
                if not consistent:
                    _alert_throttled("ownership-mismatch:" + sym,
                        f"🚨 OWNERSHIP/BALANCE MISMATCH {sym}: {mismatch}. Automated market exits are paused for this coin; no wallet quantity will be absorbed into the bot position. Check Bitget and reconcile ownership manually.", every=300)
                    continue
            if wallet_qty is not None and wallet_qty > 0 and wallet_qty * price < 1.0:
                # A positive sub-$1 wallet balance is still-held dust, not evidence that a stop filled.
                # Keep it tracked and avoid repeated market-sell attempts below the exchange minimum.
                _alert_throttled("dust-managed:" + sym,
                    f"🧹 DUST HELD {sym}: {wallet_qty:.8g} remains in the wallet (about {wallet_qty * price:.4f} USDT); position stays tracked and no market sell is attempted below the order minimum.", every=3600)
                continue

            if wallet_qty is not None and wallet_qty <= 0:
                fill_px, fill_qty, exit_fee, exact, fee_estimated = closed_stop_fill(p)
                if not exact and not PAPER["on"]:
                    first = STATE.setdefault("gone_first", {}).setdefault(sym, time.time())
                    if time.time() - first < 180: continue      # fill history can lag: look again on the next cycles
                    if price > float(p['stop_loss']) * 1.01:    # price is well above the stop, so no stop could have filled: manual sale/transfer
                        STATE["gone_first"].pop(sym, None); remove_position(sym, "balance gone (unverified)")
                        send_alert(f"⚠️ {sym}: the coins left the wallet but Bitget shows no stop order filled and the price is above the stop. Looks like a manual sale or transfer. Position removed WITHOUT booking PnL - please verify in Bitget.", layer="alert"); continue
                STATE.get("gone_first", {}).pop(sym, None)
                entry_fee = float(p.get('entry_fee_usdt') or 0)
                entry_fee_alloc = entry_fee
                pnl = (fill_px - p['entry_price']) * fill_qty - entry_fee_alloc - exit_fee
                record_pnl(daily_realised_net(p, fill_px, fill_qty, entry_fee_alloc, exit_fee)); log_trade(sym, p['entry_price'], fill_px, fill_qty, pnl, "exchange stop", (fill_px-p['entry_price'])*fill_qty, entry_fee_alloc, exit_fee, exact, fee_estimated or bool(p.get('entry_fee_estimated')), p.get('kind'))
                kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600)
                _rebuy_note(sym, fill_px, p['entry_price'], "exchange stop", usdt=max(0.0, fill_px * fill_qty - exit_fee))
                remove_position(sym, "exchange stop")
                bgb_convert_sold_dust([sym])
                tag = "actual exchange fill" if exact else "ESTIMATE: Bitget fill history unavailable; slippage may differ"
                send_alert(f"🔴 *EXCHANGE STOP* {sym}\nExit {fill_px:.8g} | Net PnL {pnl:+.2f} USDT (entry fee ${entry_fee_alloc:.4f}, exit fee ${exit_fee:.4f})\n{tag}", layer="alert"); continue

            peak = max(p['peak_price'] or p['entry_price'], price)
            if peak != p['peak_price']: update_position(sym, peak_price=peak)

            # Ratchet the exchange-side trigger with the bot's trail. Never lower a stop.
            trail = max(float(p['stop_loss']), peak * (1 - trail_pct / 100))
            if trail > float(p['stop_loss']) * (1 + EXCHANGE_TRAIL_STEP_PCT / 100) and trail < price * 0.997 and time.time() - STATE.get("trail_try:" + sym, 0) >= 60:
                STATE["trail_try:" + sym] = time.time()
                new_sl = _stop_cmp_price(sym, trail)      # store exactly what Bitget will hold
                if replace_stop_safely(sym, float(p['quantity']), new_sl):
                    update_position(sym, stop_loss=new_sl)
                    p['stop_loss'] = new_sl
                else:
                    _alert_throttled("trail:" + sym, f"⚠️ TRAIL UPDATE NOT VERIFIED: {sym}; kept prior stop {float(p['stop_loss']):.8g}. Bot-side trail remains active.")

            # Hard stop first, then trailing stop.
            if price <= p['stop_loss']: exit_position(p, price, "STOP")
            else:
                why_ = _safety_exit(p, sym, price) if str(p.get('kind') or 'manual').lower() not in ('manual', 'adopted') else None
                if why_: exit_position(p, price, why_)
                elif price <= trail: exit_position(p, price, "TRAILING EXIT")
        except Exception as e: log(f"Manage error {sym}: {e}"); note_error("manage", e)

# ---------------- PULLBACK GATE ----------------
def cooldown_left(sym):
    try: return max(0.0, float(kv_get("cd:" + sym, 0) or 0) - time.time())
    except Exception: return 0.0

def gain_15m(sym):
    c = [x[4] for x in _closed_ohlcv(exchange.fetch_ohlcv(sym, '5m', limit=6), '5m')]
    return (c[-1] / c[-4] - 1) * 100 if len(c) >= 4 else None

def gate_check(sym, t):
    fails = []; rsi = None
    if is_untradable(sym): fails.append("API can't trade this coin (Bitget refused it)")
    _ts = top_token_set()
    if _ts is not None and sym.split('/')[0] not in _ts: fails.append("not in the bot's coin database")
    try:
        pct, vol = t.get('percentage'), t.get('quoteVolume')
        if pct is None: fails.append("no 24H Change")
        elif not (MIN_24H < pct < MAX_24H): fails.append(f"24H Change {pct:+.1f}% outside {MIN_24H}-{MAX_24H}%")
        if not vol or vol < MIN_VOLUME_USDT: fails.append(f"volume below standard entry minimum ${MIN_VOLUME_USDT:,.0f} (revival watch starts at ${VOLUME_MONITOR_USDT:,.0f})")
        bid, ask = t.get('bid'), t.get('ask')
        if bid is None or ask is None or float(bid or 0) <= 0 or float(ask or 0) <= 0 or float(ask) < float(bid):
            fails.append("bid/ask unavailable or invalid")
        else:
            sp = (float(ask) - float(bid)) / float(ask) * 100
            if sp > GATE_MAX_SPREAD_PCT: fails.append(f"spread {sp:.2f}% too wide")
        if cooldown_left(sym) > 0: fails.append("cooling down")
        if not fails:
            ok, rsi, ext = check_setup(sym)
            if rsi is None: fails.append("no candle data")
            elif not ok:
                if not (RSI_MIN <= rsi <= RSI_MAX): fails.append(f"RSI {rsi:.0f} outside {RSI_MIN:.0f}-{RSI_MAX:.0f}")
                if ext is not None and ext > MAX_EXTENSION_PCT: fails.append(f"stretched {ext:.1f}% above MA10")
                if not any("RSI" in f or "stretched" in f for f in fails): fails.append("trend gate")
            g = gain_15m(sym)
            if g is None: fails.append("no 15m data")
            elif g > GATE_MAX_15M_PCT: fails.append(f"vertical spike +{g:.1f}% in 15m")
            if not fails:
                vf = verdict_block(sym, t)
                if vf: fails.append(f"verdict {vf}")
    except Exception as e:
        fails.append(f"gate error: {str(e)[:60]}"); note_error("gate", e)
    return (not fails), fails, rsi

# ---------------- MARKET-CAP EXCLUSION ----------------
_TOP15_FALLBACK = {"BTC", "ETH", "USDT", "BNB", "XRP", "USDC", "SOL", "TRX", "DOGE", "ADA", "BCH", "LINK", "HYPE", "XLM", "SUI"}
_TOP15_CACHE = {"at": 0.0, "symbols": set(_TOP15_FALLBACK)}

def top15_marketcap_symbols(force=False):
    """Refresh top-15 market-cap symbols periodically; retain last good result on API failure."""
    if not force and time.time() - _TOP15_CACHE["at"] < 21600:
        return set(_TOP15_CACHE["symbols"])
    if not cg_ready(): return set(_TOP15_CACHE["symbols"])
    try:
        r = requests.get("https://api.coingecko.com/api/v3/coins/markets",
                         params={"vs_currency": "usd", "order": "market_cap_desc", "per_page": 15, "page": 1, "sparkline": "false"}, timeout=8)
        if getattr(r, "status_code", 200) == 429: cg_hit(r)
        r.raise_for_status()
        rows = r.json()
        symbols = {str(x.get("symbol", "")).upper() for x in rows if x.get("symbol")}
        if len(symbols) >= 10:
            _TOP15_CACHE.update(at=time.time(), symbols=symbols)
        else:
            log("top-15 market-cap API returned too few symbols; retaining cached exclusions")
    except Exception as e:
        _TOP15_CACHE["at"] = time.time() - 21600 + 1800      # retry in 30 min, not on every scan
        log(f"top-15 market-cap refresh postponed (CoinGecko busy); using the saved list: {str(e)[:60]}")
    return set(_TOP15_CACHE["symbols"])

# ---------------- PULLBACK SCAN ----------------
def _scan_note(kind, status):
    STATE.setdefault("scan", {})[kind] = {"t": time.time(), "status": status}

def update_market_regime():
    """Classify the broad spot market once per scan cycle; fail closed when breadth/BTC data is unavailable."""
    rows = token_universe()
    if not rows or len(rows) < 20:
        info = {"name": "UNCERTAIN", "allowed": set(), "reason": "insufficient market breadth", "up": None, "median": None}
        STATE["market_regime"] = info
        return info
    changes = [float(r[1]) for r in rows if len(r) > 1 and r[1] is not None]
    if len(changes) < 20:
        info = {"name": "UNCERTAIN", "allowed": set(), "reason": "incomplete market breadth", "up": None, "median": None}
        STATE["market_regime"] = info
        return info
    changes.sort()
    up = sum(1 for x in changes if x > 0) / len(changes)
    median = changes[len(changes) // 2]
    abs_changes = sorted(abs(x) for x in changes)
    median_abs = abs_changes[len(abs_changes) // 2]
    btc = STATE.get("btc")
    btc_blocked = STATE.get("btc_blocked")
    if btc is None or btc_blocked is None:
        name, allowed, reason = "UNCERTAIN", set(), "BTC regime unavailable"
    elif median_abs >= REGIME_MEDIAN_MOVE_PAUSE_PCT or abs(float(btc[1])) >= REGIME_BTC_MOVE_PAUSE_PCT:
        name, allowed, reason = "HIGH_VOLATILITY", set(), "market volatility elevated; new entries paused"
    elif btc_blocked or up < 0.38 or median < -1.0:
        name, allowed, reason = "BEARISH", ({"bounce"} if not btc_blocked else set()), "weak breadth/BTC; only confirmed bounce setups" if not btc_blocked else "BTC safety filter is blocking new entries"
    elif up >= 0.58 and median >= 0.5:
        name, allowed, reason = "TRENDING_BULLISH", {"pullback", "momentum", "breakout", "verdict", "ai"}, "positive breadth and market momentum"
    elif 0.42 <= up <= 0.58 and -1.0 <= median <= 1.0:
        name, allowed, reason = "RANGING", {"pullback", "bounce", "verdict"}, "mixed breadth; favour pullback/bounce setups"
    else:
        name, allowed, reason = "UNCERTAIN", set(), "mixed signals; waiting for clearer market direction"
    info = {"name": name, "allowed": allowed, "reason": reason, "up": up, "median": median, "median_abs": median_abs, "t": time.time()}
    STATE["market_regime"] = info
    return info

def regime_allows(kind):
    """Single permission check for automatic entries; it never manages or closes open positions."""
    if not REGIME_ROUTER_ENABLED: return True
    info = STATE.get("market_regime") or update_market_regime()
    ok = kind in (info.get("allowed") or set())
    if not ok: _scan_note("regime", f"{info.get('name', 'UNCERTAIN')}: {kind} paused — {info.get('reason', 'no suitable regime')}")
    return ok

def scan_and_buy():
    if not STRATEGY_PULLBACK: _scan_note("pb", "OFF"); return False
    npos = len(get_positions())
    # Keep discovery active while pause, regime, AI plan or position limits block execution.
    auto_allowed = (trading_allowed() and npos < MAX_OPEN_POSITIONS
                    and regime_allows("pullback") and plan_allows("pullback"))
    btc_clear = btc_ok()   # BTC down only blocks BUYING: the scan below keeps running so Gates and the scanner monitor stay fresh
    tickers = exchange.fetch_tickers(); cands = []
    held = {p['symbol'] for p in get_positions()}; top15 = top15_marketcap_symbols(); topset = top_token_set()
    for sym, t in tickers.items():
        base = sym.split('/')[0]
        if not market_is_active_spot_usdt(sym): continue
        if not sym.endswith('/USDT') or ':' in sym or base in STABLES or base in EXCLUDE_COINS or base in top15 or sym in held or is_stock_token(base) or (topset is not None and base not in topset): continue
        if re.search(r'\d+[LS]$', base): continue
        if (t.get('percentage') or 0) > 0 and (t.get('quoteVolume') or 0) >= VOLUME_MONITOR_USDT and t.get('last'): cands.append((sym, t))
    cands.sort(key=lambda x: x[1].get('quoteVolume') or 0, reverse=True)
    universe = sum(1 for k in tickers if k.endswith('/USDT') and ':' not in k)
    cands = cands[:PULLBACK_MAX_CANDIDATES]; t0 = time.time()
    res = scan_map(lambda c: (c[0], c[1], *gate_check(c[0], c[1])), cands)      # all workers in parallel, volume order kept
    STATE["gates"] = [(sym, ok, fails) for sym, t, ok, fails, rsi in res]
    STATE["gate_rows"] = [(sym, t.get('percentage'), rsi, ok, fails) for sym, t, ok, fails, rsi in res]
    STATE["volume_tiers"] = {sym: ("STRONG" if float(t.get("quoteVolume") or 0) >= VOLUME_STRONG_CONFIRM_USDT else "BASE")
                              for sym, t, ok, fails, rsi in res}
    STATE.setdefault("scanstat", {})["pb"] = {"universe": universe, "n": len(cands), "secs": time.time() - t0, "workers": min(SCAN_WORKERS, max(1, len(cands))), "rps_cap": SCAN_RPS, "candidate_cap": PULLBACK_MAX_CANDIDATES}
    for sym, t, ok, fails, rsi in res:
        if not ok: continue
        chg, vol = t['percentage'], t['quoteVolume']
        STATE["best"] = (sym, chg, rsi, time.time())
        if not auto_allowed or not btc_clear: continue
        decision, reason = "BUY", "Bot technical strategy and risk filters passed; AI is reserved for manual-buy screening"
        if decision == "BUY":
            try:
                if any(p["symbol"] == sym for p in get_positions()): continue
                if not gate_auto("pullback", sym, f"Price {t.get('last')} · 24H {chg:+.1f}% · 1H RSI {rsi:.0f}\nBot reason: {reason}"): continue
                if open_trade(sym, chg, rsi, reason): _scan_note("pb", f"bought {sym}"); return True
            except Exception as e: log(f"Buy error {sym}: {e}"); note_error("buy", e)
    g = STATE["gates"]; npass = sum(1 for x in g if x[1])
    _scan_note("pb", f"scanned {len(g)} candidates (top-15 mcap excluded) in {STATE['scanstat']['pb']['secs']:.1f}s · {npass} passed gates · " + ("auto-buy paused/limited" if not auto_allowed else "buy BLOCKED by BTC filter" if not btc_clear and npass else "no buy"))
    return False

# ---------------- MOMENTUM SCREENER ----------------
def momentum_score(sym, t, o1h, o4h):
    if not o1h or len(o1h) < 50: return 0, {}
    closes = [c[4] for c in o1h]
    price = t.get('last') or closes[-1]
    pct = t.get('percentage') or 0
    rsi = rsi_wilder(closes)
    adx = _adx(o1h, 14)
    e20, e50 = _ema(closes, 20), _ema(closes, 50)
    trend_ok = bool(e20 and e50 and e20 > e50)
    trend_4h = False
    if o4h and len(o4h) >= 20:
        e4 = _ema([c[4] for c in o4h], 20)
        trend_4h = bool(e4 and price > e4)
    vols = [c[5] for c in o1h[-24:]]
    vol_ratio = 1.0
    if len(vols) >= 24:
        a, b = sum(vols[:12]) / 12, sum(vols[12:]) / 12
        if a > 0: vol_ratio = b / a
    obv_up = (_obv_slope(o1h, 10) or 0) > 0
    s = 0
    if trend_ok: s += 20
    if trend_4h: s += 10
    if adx and adx > 25: s += 15
    elif adx and adx > 20: s += 8
    if rsi:
        if 55 <= rsi <= 75: s += 15
        elif 50 <= rsi < 55 or 75 < rsi <= 80: s += 8
    if 0 < pct <= 25: s += 15 if pct >= 5 else 10
    elif 25 < pct <= 40: s += 5
    if vol_ratio >= 2.0: s += 15
    elif vol_ratio >= 1.3: s += 10
    elif vol_ratio >= 1.0: s += 5
    if obv_up: s += 10
    return min(100, s), {"rsi": rsi, "adx": adx, "trend": trend_ok, "trend_4h": trend_4h, "vol_ratio": vol_ratio, "obv_up": obv_up}

def fake_risk_score(sym, t, o1h):
    flags, risk, hard = [], 0, False
    pct = t.get('percentage') or 0
    vol = t.get('quoteVolume') or 0
    bid, ask = t.get('bid'), t.get('ask')
    if vol < MOMENTUM_MIN_VOLUME:
        flags.append(f"vol ${vol/1e6:.1f}M"); hard = True
    if bid and ask and ask > 0:
        sp = (ask - bid) / ask * 100
        if sp > GATE_MAX_SPREAD_PCT: flags.append(f"spread {sp:.2f}%"); hard = True
    if o1h:
        c = o1h[-1]; upper = c[2] - max(c[1], c[4])
        if c[4] > 0 and upper / c[4] * 100 > 2.0: flags.append("upper wick"); hard = True
        if len(o1h) >= 2:
            d1h = (o1h[-1][4] / o1h[-2][4] - 1) * 100
            if d1h < 0 and pct > 15: flags.append("1h reversal"); hard = True
        rsi = rsi_wilder([c[4] for c in o1h])
        if rsi and rsi > 80: flags.append(f"RSI {rsi:.0f}"); risk += 15
    if pct > 50: flags.append(f"24h +{pct:.0f}%"); risk += 25
    return min(100, risk), hard, flags

def momentum_screener():
    # scanning never stops when BTC is down; only buying is gated (see scan_and_buy_momentum)
    try: tickers = exchange.fetch_tickers()
    except Exception as e: log(f"momentum tickers err: {e}"); return []
    # Pre-fetch BTC 1h once for relative strength comparison
    btc_1h = None
    if MOMENTUM_USE_RELATIVE_STRENGTH:
        try: btc_1h = _closed_ohlcv(exchange.fetch_ohlcv('BTC/USDT', '1h', limit=MOMENTUM_RS_LOOKBACK_H + 2), '1h')
        except Exception as e: log(f"momentum BTC RS fetch err: {e}")
    cheap = []; top15 = top15_marketcap_symbols(); topset = top_token_set()
    for sym, t in tickers.items():
        base = sym.split('/')[0]
        if not market_is_active_spot_usdt(sym): continue
        if not sym.endswith('/USDT') or ':' in sym: continue
        if base in STABLES or base in EXCLUDE_COINS or base in top15 or is_stock_token(base) or (topset is not None and base not in topset): continue
        if re.search(r'\d+[LS]$', base): continue
        pct, vol = t.get('percentage'), t.get('quoteVolume') or 0
        if pct is None or pct < 3 or pct > MOMENTUM_MAX_24H or vol < MOMENTUM_MIN_VOLUME: continue
        cheap.append((sym, t))
    cheap.sort(key=lambda x: x[1].get('quoteVolume') or 0, reverse=True)
    out = []; mon = []
    universe = sum(1 for k in tickers if k.endswith('/USDT') and ':' not in k); t0 = time.time()
    def _work(item):
        sym, t = item
        try:
            o1h = _closed_ohlcv(exchange.fetch_ohlcv(sym, '1h', limit=60), '1h')
            o4h = _closed_ohlcv(exchange.fetch_ohlcv(sym, '4h', limit=30), '4h')
            ms, comp = momentum_score(sym, t, o1h, o4h)
            rsi_1h = comp.get("rsi"); cl = [c[4] for c in o1h] if o1h else []
            m = {"sym": sym, "score": ms, "price": t.get('last') or (cl[-1] if cl else 0), "pct": t.get('percentage') or 0,
                 "rsi": rsi_1h, "rsi_4h": None, "risk": 0, "rs": None, "ai_approved": None, "why": "",
                 "ma5": sum(cl[-5:]) / 5 if len(cl) >= 5 else None, "ma10": sum(cl[-10:]) / 10 if len(cl) >= 10 else None,
                 "ma20": sum(cl[-20:]) / 20 if len(cl) >= 20 else None}
            mon.append(m)
            if ms < 30: m["why"] = f"score {ms}<30"; return
            if rsi_1h is None or rsi_1h > MOMENTUM_MAX_RSI_1H: m["why"] = "no RSI" if rsi_1h is None else f"RSI 1h {rsi_1h:.0f} high"; return
            rsi_4h = rsi_wilder([c[4] for c in o4h]) if o4h and len(o4h) >= 20 else None
            m["rsi_4h"] = rsi_4h
            if rsi_4h is None or rsi_4h > MOMENTUM_MAX_RSI_4H: m["why"] = "no 4h RSI" if rsi_4h is None else f"RSI 4h {rsi_4h:.0f} high"; return
            fr, hard, flags = fake_risk_score(sym, t, o1h)
            m["risk"] = fr
            if hard: m["why"] = "risk: " + ", ".join(flags)[:30]; return
            # Relative strength — coin must outperform BTC over lookback
            if MOMENTUM_USE_RELATIVE_STRENGTH:
                if btc_1h is None or len(btc_1h) < MOMENTUM_RS_LOOKBACK_H + 1: m["why"] = "no BTC data for RS"; return
                if len(o1h) < MOMENTUM_RS_LOOKBACK_H + 1: m["why"] = "short history"; return
                btc_change = (btc_1h[-1][4] / btc_1h[-MOMENTUM_RS_LOOKBACK_H - 1][4] - 1) * 100
                coin_change = (o1h[-1][4] / o1h[-MOMENTUM_RS_LOOKBACK_H - 1][4] - 1) * 100
                rs = coin_change - btc_change; m["rs"] = rs
                if rs < MOMENTUM_RS_MIN_PCT: m["why"] = f"RS {rs:+.1f}% vs BTC"; return
            else:
                rs = None
            atr = _atr(o1h, 14)
            if not atr: m["why"] = "no ATR"; return
            out.append({"sym": sym, "score": ms, "risk": fr, "pct": t.get('percentage') or 0,
                        "flags": flags, "rsi": rsi_1h, "rsi_4h": rsi_4h,
                        "price": t.get('last') or 0, "vol": t.get('quoteVolume') or 0,
                        "atr": atr, "rs": rs, "ai_approved": None, "ai_reason": ""})
        except Exception as e: log(f"momentum score {sym}: {e}")
    scan_map(_work, cheap[:MOMENTUM_MAX_CANDIDATES])                       # every candidate scored in parallel
    STATE.setdefault("scanstat", {})["mo"] = {"universe": universe, "n": len(cheap[:MOMENTUM_MAX_CANDIDATES]), "secs": time.time() - t0, "workers": min(SCAN_WORKERS, max(1, len(cheap))), "rps_cap": SCAN_RPS, "candidate_cap": MOMENTUM_MAX_CANDIDATES}
    # Transparent tie-breaks: strongest score first, then lower manipulation risk,
    # stronger relative strength and deeper liquidity. No risk limit is bypassed.
    def _rank_key(x):
        rs = x.get("rs")
        return (float(x.get("score") or 0), -float(x.get("risk") or 0),
                float(rs) if rs is not None else -1e9, float(x.get("vol") or 0))
    out.sort(key=_rank_key, reverse=True)
    to_check = out[:min(MOMENTUM_AI_POOL, len(out))]

    if MOMENTUM_AI_GATE and to_check:
        def _check(r):
            try:
                dec, reason = ask_ai_momentum(r["sym"], r["pct"], r["vol"], r["rsi"], r["rsi_4h"], r["score"], r["risk"], r.get("rs"))
                return (r["sym"], dec == "BUY", reason)
            except Exception as e:
                return (r["sym"], False, f"AI error: {str(e)[:80]}")
        with CtxPool(max_workers=min(5, len(to_check))) as ex:
            results = list(ex.map(_check, to_check))
        verdicts = {s: (ok, reason) for s, ok, reason in results}
        for r in to_check:
            ok, reason = verdicts.get(r["sym"], (False, "no AI verdict"))
            r["ai_approved"] = ok; r["ai_reason"] = reason
    else:
        for r in to_check:
            r["ai_approved"] = not MOMENTUM_AI_GATE
            r["ai_reason"] = "gate off" if not MOMENTUM_AI_GATE else ""

    approved = [r for r in to_check if r.get("ai_approved") is True]
    approved.sort(key=_rank_key, reverse=True)
    # scanner monitor: the best coins scanned this round, whether or not they passed every filter
    done = {r["sym"]: r for r in out}; pool = {r["sym"] for r in to_check}
    for m in mon:
        r = done.get(m["sym"])
        if r is None: continue
        m["ai_approved"] = r.get("ai_approved")
        if m["sym"] not in pool: m["why"] = "below AI pool"
        elif r.get("ai_approved") is not True: m["why"] = "AI rejected"
    mon.sort(key=lambda x: x["score"], reverse=True)
    STATE["monitor"] = {"t": time.time(), "n": len(cheap), "scored": len(mon), "rows": mon[:8]}
    return approved[:MOMENTUM_TOP_N]

def _is_buy_advice(r):
    return (r.get("score", 0) >= MOMENTUM_MIN_SCORE
            and r.get("risk", 100) <= MOMENTUM_MAX_FAKE_RISK
            and r.get("rsi") is not None and r.get("rsi") <= MOMENTUM_MAX_RSI_1H
            and r.get("rsi_4h") is not None and r.get("rsi_4h") <= MOMENTUM_MAX_RSI_4H
            and r.get("ai_approved") is True
            and (not MOMENTUM_USE_RELATIVE_STRENGTH or (r.get("rs") is not None and r.get("rs") >= MOMENTUM_RS_MIN_PCT)))

def momentum_scan():
    if not STRATEGY_MOMENTUM: return
    if time.time() - STATE.get("momentum_last_scan", 0) < MOMENTUM_SCAN_SECONDS: return
    STATE["momentum_last_scan"] = time.time()
    # Discovery is independent of trade permission; execution remains gated in scan_and_buy_momentum().
    try:
        STATE["momentum"] = momentum_screener()
        _scan_note("mo", f"screened {(STATE.get('monitor') or {}).get('scored', 0)} of {STATE['scanstat']['mo']['universe']} coins in {STATE['scanstat']['mo']['secs']:.1f}s ({STATE['scanstat']['mo']['workers']} workers) · {sum(1 for r in STATE['momentum'] if _is_buy_advice(r))} buy-advice")
    except Exception as e: log(f"momentum_scan err: {e}"); _scan_note("mo", f"screen error: {str(e)[:60]}")

def scan_and_buy_momentum():
    if not STRATEGY_MOMENTUM or not MOMENTUM_AUTO_BUY: return False
    if not regime_allows("momentum"): _scan_note("mo_buy", "paused by market-regime selector"); return False
    if not plan_allows("momentum"): _scan_note("mo_buy", "OFF today - AI vote"); return False
    if not trading_allowed() or len(get_positions()) >= MAX_OPEN_POSITIONS: _scan_note("mo_buy", "no buy - paused / max positions"); return False
    if MOMENTUM_USE_BTC_FILTER and not btc_ok(): _scan_note("mo_buy", "no buy - BTC filter blocking"); return False
    # ensure BTC state known (for reduced size logic) even if pullback is off
    if STATE.get("btc_blocked") is None: btc_ok()
    key = f"momo_count:{today()}"
    try: count = int(kv_get(key, 0) or 0)
    except Exception: count = 0
    if count >= MOMENTUM_MAX_PER_DAY: _scan_note("mo_buy", f"daily limit used {count}/{MOMENTUM_MAX_PER_DAY}"); return False
    candidates = [r for r in (STATE.get("momentum") or []) if _is_buy_advice(r)]
    candidates.sort(key=lambda r: (float(r.get("score") or 0), -float(r.get("risk") or 0),
                                   float(r.get("rs")) if r.get("rs") is not None else -1e9,
                                   float(r.get("vol") or 0)), reverse=True)
    if not candidates: _scan_note("mo_buy", "no buy-advice coins"); return False
    held = {p['symbol'] for p in get_positions()}
    btc_down = bool(STATE.get("btc_blocked"))
    for r in candidates:
        sym = r["sym"]
        if sym in held: continue
        try:
            t = exchange.fetch_ticker(sym)
            price = t.get('last')
            if not price: continue
            if price > r["price"] * (1 + MOMENTUM_ANTI_CHASE_PRICE): continue
            current_pct = t.get('percentage') or 0
            if current_pct - r["pct"] > MOMENTUM_ANTI_CHASE_24H: continue
            o1h = _closed_ohlcv(exchange.fetch_ohlcv(sym, '1h', limit=60), '1h')
            current_rsi_1h = rsi_wilder([c[4] for c in o1h])
            if current_rsi_1h is None or current_rsi_1h > MOMENTUM_MAX_RSI_1H: continue
            if abs(current_rsi_1h - r["rsi"]) > MOMENTUM_RSI_DRIFT_MAX: continue
            o4h = _closed_ohlcv(exchange.fetch_ohlcv(sym, '4h', limit=30), '4h')
            current_rsi_4h = rsi_wilder([c[4] for c in o4h]) if len(o4h) >= 20 else None
            if current_rsi_4h is None or current_rsi_4h > MOMENTUM_MAX_RSI_4H: continue
            ok, fails, _ = gate_check(sym, t)
            if not ok: continue
            timing = entry_timing(sym, t, force=True)
            if timing.get("label") == "LATE": continue
            atr = _atr(o1h, 14)
            if not atr or atr <= 0: continue
            stop_mult = MOMENTUM_ATR_STOP_MULT_BTC_DOWN if (btc_down and MOMENTUM_BTC_DOWN_SAFETY) else MOMENTUM_ATR_STOP_MULT
            sl = min(price - stop_mult * atr, price * (1 - DCA_MIN_STOP_PCT / 100.0))
            tp1 = price + MOMENTUM_ATR_TP1_MULT * atr
            sl_pct = (price - sl) / price * 100
            tp_pct = (tp1 - price) / price * 100
            if sl_pct <= 0 or sl_pct > MOMENTUM_MAX_STOP_PCT: continue
            if tp_pct / sl_pct < MOMENTUM_MIN_RR: continue
            if not gate_auto("momentum", sym, f"Price {price:.6g} · 24H {current_pct:+.1f}% · 1H RSI {current_rsi_1h:.0f} · 4H RSI {current_rsi_4h:.0f}\nStop {sl_pct:.1f}% below · projected RR reference +{tp_pct:.1f}% (not an automatic sell)"): continue
            qready,qreason=qualification_gate(sym,"momentum")
            if not qready:
                _scan_note("mo_buy",f"{sym} awaiting six-stage qualification: {qreason[:100]}")
                continue
            with EXEC_LOCK:
                # Revalidate qualification and permissions immediately before order submission.
                qready,qreason=qualification_gate(sym,"momentum-final")
                if not qready:
                    _scan_note("mo_buy",f"blocked {sym}: qualification not current ({qreason[:100]})")
                    continue
                if not regime_allows("momentum") or not plan_allows("momentum"): continue
                if not trading_allowed() or any(p["symbol"] == sym for p in get_positions()) or len(get_positions()) >= MAX_OPEN_POSITIONS: continue
                bot_health, _, _ = health_scores()
                if bot_health < ENTRY_HEALTH_FLOOR: continue
                free_now = float((exchange.fetch_balance().get("free") or {}).get("USDT", 0) or 0)
                spend = default_trade_budget(free_now, position_size_momentum(sl_pct, btc_down=btc_down), bot_reserve_room(free_now))
                if spend < MIN_TRADE_USDT: return False
                try: o = place_market_buy(sym, spend, minimum_gross=MIN_TRADE_USDT, automatic_route="momentum")
                except UntradableError as e: send_alert(f"🚫 SKIPPED {sym}: {e}", layer="alert"); return False
                px, filled, fee = fill_info(o, sym, spend / price)
                qty = max(0.0, filled - fee)
                if qty <= 0: return False
                entry_fee_usdt, fee_estimated = order_fee_usdt(o, sym, px, filled, with_meta=True)
                # Re-anchor the ATR-derived stop/target to the actual average fill, not the pre-order ticker.
                sl = px * (1 - sl_pct / 100)
                tp1 = px * (1 + tp_pct / 100)
                add_position(sym, px, qty, sl, tp1_price=tp1, trail_pct=MOMENTUM_TRAIL_PCT, kind="momentum", entry_fee_usdt=entry_fee_usdt, entry_fee_estimated=fee_estimated)
                sid = bool(ensure_stop(next((p for p in get_positions() if p["symbol"] == sym), {"symbol": sym, "quantity": qty, "stop_loss": sl})))
                kv_set(key, count + 1)
            kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600)
            btc_note = "⚠️ BTC DOWN (reduced size)" if btc_down else "✅ BTC ok"
            rs_note = f"RS +{r['rs']:.1f}% vs BTC" if r.get("rs") is not None else "RS off"
            send_alert(
                f"🚀 MOMENTUM BUY: {sym}\n"
                f"Spent ${_spent(o, spend):.2f} (fee included) @ {px:.6g} | {btc_note}\n"
                f"Score {r['score']}/100 | Risk {r['risk']}/100 | {rs_note}\n"
                f"RSI {r['rsi']:.0f} (1h) | {r['rsi_4h']:.0f} (4h)\n"
                f"Stop {sl:.6g} (−{sl_pct:.2f}%) | Trail {MOMENTUM_TRAIL_PCT:g}% from the highest price\n"
                f"Exit: stop or trailing stop | {'✅ verified' if sid else '⚠️ pending'}\n"
                f"🧠 {r.get('ai_reason','')[:120]}",
                layer="alert")
            _scan_note("mo_buy", f"bought {sym}")
            return True
        except Exception as e:
            log(f"momentum buy err {sym}: {e}"); note_error("momentum_buy", e)
    _scan_note("mo_buy", f"{len(candidates)} advice coin(s) rejected by live re-check")
    return False

# ---------------- APPROVAL MODE: the bot finds the trade, the AIs check it, YOU press YES or NO ----------------
APPROVAL_MODE = False  # automatic trading never waits for user approval
PROPOSAL_TTL_MIN = _eint("PROPOSAL_TTL_MIN", "20")
PROP = {}

def save_proposals():
    """Persist pending YES/NO proposals so a process restart does not silently discard them."""
    try:
        now = time.time()
        data = {str(k): v for k, v in PROP.items()
                if isinstance(v, dict) and v.get("state") == "pending"
                and now - float(v.get("t") or 0) < PROPOSAL_TTL_MIN * 60}
        kv_set("pending_proposals", json.dumps(data, separators=(",", ":")))
    except Exception as e: log(f"proposal persistence: {str(e)[:100]}")

def restore_proposals():
    """Restore only still-valid pending proposals; expired proposals are never executed after restart."""
    try:
        raw = kv_get("pending_proposals", "{}") or "{}"
        data = json.loads(raw)
        now = time.time()
        PROP.clear()
        if isinstance(data, dict):
            for k, v in data.items():
                if (isinstance(v, dict) and v.get("state") == "pending"
                        and now - float(v.get("t") or 0) < PROPOSAL_TTL_MIN * 60
                        and v.get("sym") and v.get("coin")):
                    PROP[str(k)] = v
        save_proposals()
    except Exception as e: log(f"proposal restore: {str(e)[:100]}")

def prop_pending():
    now = time.time(); return sorted([p for p in PROP.values() if p["state"] == "pending" and now - p["t"] < PROPOSAL_TTL_MIN * 60], key=lambda p: p["t"])

def prop_row():
    pend = prop_pending()
    if not pend: return None
    p = pend[0]; more = f" (+{len(pend) - 1})" if len(pend) > 1 else ""
    return [{"text": f"✅ YES {p['coin']}{more}", "callback_data": f"pa:y:{p['id']}"}, {"text": "❌ NO", "callback_data": f"pa:n:{p['id']}"}]

def screen_pack(sym, x):
    """Everything the 10-point screen asks about, measured by the bot, so the AIs score real numbers instead of missing data."""
    L = []
    f = lambda v, p=6: "n/a" if v is None else (f"{v:.{p}g}" if isinstance(v, (int, float)) else str(v))
    L.append(f"1H: price {f(x.get('price'))}, RSI {f(x.get('rsi'), 3)}, MA5 {f(x.get('ma5'))}, MA10 {f(x.get('ma10'))}, MA20 {f(x.get('ma20'))}, "
             f"price is {f(x.get('extension'), 3)}% above MA20, 24H change {f(x.get('change24'), 3)}%, timing {x.get('label')} ({x.get('reason')})")
    L.append("Volume: now x" + f(x.get("volx"), 3) + " of the previous 20-hour average (>=1.0 means volume confirms the move)")
    t4 = tf4_data(sym)
    L.append(f"4H: price {f(t4['p4'])}, MA5 {f(t4['m5_4'])}, MA10 {f(t4['m10_4'])}, RSI {f(t4.get('rsi4'), 3)}" if t4 else "4H: unavailable")
    try:
        t = exchange.fetch_ticker(sym); bid, ask = t.get("bid"), t.get("ask"); qv = float(t.get("quoteVolume") or 0)
        sp = (float(ask) - float(bid)) / float(ask) * 100 if bid and ask else None
        L.append(f"Liquidity: 24h volume ${qv:,.0f} (monitor ${VOLUME_MONITOR_USDT:,.0f} · standard entry ${MIN_VOLUME_USDT:,.0f} · strong confirmation ${VOLUME_STRONG_CONFIRM_USDT:,.0f}, {'PASS' if qv >= MIN_VOLUME_USDT else 'WATCH ONLY'}); "
                 f"spread {f(sp, 3)}% (bot maximum {GATE_MAX_SPREAD_PCT}%, {'PASS' if sp is not None and sp <= GATE_MAX_SPREAD_PCT else 'FAIL'})")
    except Exception: L.append("Liquidity/spread: unavailable")
    try:
        b = STATE.get("btc"); bt = exchange.fetch_ticker("BTC/USDT"); bc = bt.get("percentage")
        L.append(f"BTC: 1H RSI {f(b[0], 3) if b else 'n/a'}, 1H move {f(b[1], 3) if b else 'n/a'}%, 24H {f(bc, 3)}%, bot BTC filter {'ON (blocking)' if STATE.get('btc_blocked') else 'clear'}; "
                 f"coin 24H minus BTC 24H = {f((x.get('change24') or 0) - (bc or 0), 3)}% (relative strength)")
    except Exception: L.append("BTC regime: unavailable")
    try:
        k = exchange.fetch_ohlcv(sym, "1h", limit=26); hi = [float(c[2]) for c in k]; lo = [float(c[3]) for c in k]; price = float(k[-1][4])
        r = hi[-6:]; l_ = lo[-6:]
        L.append(f"Structure (last 6 hourly candles): {sum(1 for i in range(1, 6) if r[i] > r[i - 1])}/5 higher highs, {sum(1 for i in range(1, 6) if l_[i] > l_[i - 1])}/5 higher lows; "
                 f"24h high {f(max(hi[-24:]))} is {(max(hi[-24:]) - price) / price * 100:.2f}% above price (nearest resistance); 24h low {f(min(lo[-24:]))}")
    except Exception: L.append("Structure: unavailable")
    return "LIVE MEASUREMENTS (measured by the bot just now):\n" + "\n".join(L)

def trend_check(sym, x):
    """Three-AI 10-point screen for a fresh USER-REQUESTED manual buy only."""
    fl = verdict_flag(x, x.get("change24"))
    if fl in ("FALLING KNIFE", "OVERBOUGHT"):
        return "KNIFE", f"Non-overridable bot safety gate: {fl}", 0
    voices = chat_voices(); res = {}
    base = sym.split("/")[0]; facts = ""
    try: facts = coin_facts(base)
    except Exception as _e: _swallow(_e)
    try: indicators = screen_pack(sym, x)
    except Exception as e: indicators = f"LIVE INDICATORS: price={x.get('price')}; RSI 1H={x.get('rsi')}; MA5={x.get('ma5')}; MA10={x.get('ma10')}; 24H change={x.get('change24')}% (extra data failed: {str(e)[:50]})"
    prompt = ("Assess this user's requested spot-crypto MANUAL BUY using exactly 10 criteria, grouped as seven CORE criteria (1-7) and three ADDITIONAL criteria (8-10). Score each 1 (pass) or 0 (fail), with evidence: "
              "CORE: 1 RSI 1H healthy 42-68; 2 RSI 4H healthy 45-70; 3 price above MA5 and MA10; "
              "4 MA5 above MA10 and MA20/EMA20 trend supportive; 5 quote volume meets the bot's existing liquidity threshold; "
              "6 recent volume confirms the move versus its average; 7 price structure has higher highs/higher lows or a confirmed breakout. "
              "ADDITIONAL: 8 spread/depth are liquid and within the bot's existing spread limit; 9 BTC regime and relative strength are supportive; "
              "10 volatility, distance from MAs and nearby resistance do not make entry excessively risky. "
              "Do not invent missing indicator values: score unavailable evidence as 0 and state missing data. Identify a FALLING KNIFE explicitly. "
              "7-9/10 qualifies for MANUAL consideration; exactly 10/10 qualifies for AUTO consideration only if the bot's independent scanner and strategy also qualify it. This AI screen must never trigger an automatic order or bypass bot strategy, exchange, risk or stop controls. Below 7/10 is not qualified. "
              'Reply ONLY JSON: {"call":"UPTREND|KNIFE|UNCLEAR","score":0,"checks":["1:pass/fail ..."],"reason":"max 30 words"}.\n\n'
              + indicators + "\n\nCOIN DATA\n" + (facts or f"{base}: technical detail unavailable"))
    msgs = [{"role": "system", "content": "You are a conservative technical analyst. Use only supplied live evidence. Return valid JSON only."}, {"role": "user", "content": prompt}]
    def ask(nm, f):
        try:
            d = _json_obj(f(msgs)); res[nm] = d if isinstance(d, dict) else None
        except Exception as e: log(f"manual buy AI screen {nm}: {str(e)[:60]}"); res[nm] = None
    ths = [threading.Thread(target=ask, args=(nm, f), daemon=True) for nm, f in voices]
    for t in ths: t.start()
    for t in ths: t.join(40)
    valid = []
    for nm, d in res.items():
        if not isinstance(d, dict): continue
        call = str(d.get("call", "UNCLEAR")).upper()
        try: score = max(0, min(10, int(d.get("score", 0))))
        except Exception: score = 0
        valid.append((call, score, str(d.get("reason", ""))[:100]))
    if len(valid) < 2:
        return "UNCLEAR", f"Only {len(valid)}/3 AIs returned usable screening results; at least 2 are required", len(valid)
    knives = sum(1 for call, _, _ in valid if call == "KNIFE")
    passes = sum(1 for call, score, _ in valid if call == "UPTREND" and score >= 7)
    why = next((f"{score}/10: {reason}" for call, score, reason in valid if call == "UPTREND" and score >= 7 and reason), "")
    scores = ", ".join(f"{score}/10" for _, score, _ in valid)
    if knives >= 2: return "KNIFE", f"{knives}/{len(valid)} AIs identify a falling knife; scores {scores}", len(valid)
    if passes >= 2:
        auto_consider = sum(1 for call, score, _ in valid if call == "UPTREND" and score == 10)
        tier = f"{auto_consider}/{len(valid)} returned 10/10 AUTO-consideration scores (scanner confirmation still required)" if auto_consider else "scores 7-9/10 qualify for MANUAL consideration"
        return "UPTREND", f"{passes}/{len(valid)} AIs passed the 7/10 qualification threshold; {tier}; scores {scores}" + (f"; {why}" if why else ""), len(valid)
    return "UNCLEAR", f"AI consensus not achieved; {passes}/{len(valid)} passed 7/10; scores {scores}", len(valid)

def gate_auto(kind, sym, info=""):
    """Automatic strategies are bot-owned; only critically low bot health below 15% holds entries."""
    try:
        bot_score, _, _ = health_scores()
    except Exception as e:
        _scan_note("health", f"automatic entry held: health check unavailable ({str(e)[:80]})")
        return False
    if bot_score < ENTRY_HEALTH_FLOOR:
        _scan_note("health", f"automatic entry held: bot health {bot_score}/100; required {ENTRY_HEALTH_FLOOR}/100")
        return False
    return True

def _bought(sym): return any(p["symbol"] == sym for p in get_positions())

def prop_answer(yes, pid):
    p = PROP.get(pid)
    if not p or p["state"] != "pending": send_alert("That proposal is no longer open.", layer="alert"); return
    coin, sym = p["coin"], p["sym"]
    if time.time() - p["t"] > PROPOSAL_TTL_MIN * 60:
        p["state"] = "expired"; save_proposals(); send_alert(f"Proposal for {coin} expired. Nothing bought.", layer="alert"); return
    if not yes:
        p["state"] = "no"; save_proposals(); send_alert(f"NO: {coin} skipped. Nothing bought.", layer="alert"); return
    p["state"] = "yes"; save_proposals()
    if not p["kind"] == "new":
        try:
            x = entry_timing(sym, None, force=True); fl = verdict_flag(x, x.get("change24"))
            if fl: send_alert(f"⛔ {coin} dropped: it is now {fl}. Nothing bought.", layer="alert"); return
        except Exception as _e: _swallow(_e)
    send_alert(f"✅ YES: buying {coin} now…", layer="alert")
    _L.ctx = "scan"; _L.only = sym
    try:
        if p["kind"] == "new": open_new_token(sym, NEW_BUY_USDT, auto=True)
        else:
            STATE.setdefault("approved", {})[sym] = time.time() + 300; STATE["newstrat_last"] = 0
            for fn in ((scan_and_buy,) if p["kind"] == "pullback" else (scan_and_buy_momentum,) if p["kind"] == "momentum" else (scan_new_strategies,)):
                try: fn()
                except Exception as e: log(f"approved buy {sym}: {str(e)[:80]}")
            if not _bought(sym):
                for fn in (scan_and_buy, scan_and_buy_momentum, scan_new_strategies):      # the exact strategy may not fire again: let any strategy take the approved coin
                    try: STATE["newstrat_last"] = 0; fn()
                    except Exception as _e: _swallow(_e)
                    if _bought(sym): break
            STATE.get("approved", {}).pop(sym, None)
        if not _bought(sym): send_alert(f"⚠️ {coin}: approved, but it no longer meets the buying rules (or funds / limits stop it). Nothing bought.", layer="alert")
    except Exception as e: send_alert(f"❌ {coin} approved but not bought: {str(e)[:150]}", layer="alert")
    finally: _L.only = None; _L.ctx = "out"

def manual_off(what):
    """Approval mode: you do not place manual buys or sells (the bot proposes, you approve). DCA into a held position stays open."""
    if not APPROVAL_MODE: return False
    send_alert(f"🔒 Manual {what} is off while approval mode is on. The bot finds trades and asks you YES/NO; you can DCA into a position you hold (dca COIN 5). "
               "Emergency: /break sells everything. Settings ▸ Auto-trading ▸ Ask me YES/NO turns approval mode off.", layer="out"); return True

# ---------------- BREAKOUT and OVERSOLD-BOUNCE STRATEGIES ----------------
def verdict_flag(x, c24):
    """Why a coin must not be bought / held by the bot: 'OVERBOUGHT', 'FALLING KNIFE' or 'SELL'. None = fine (or not enough data)."""
    rsi, p, m5, m10 = x.get("rsi"), x.get("price"), x.get("ma5"), x.get("ma10")
    if rsi is None or p is None or m5 is None or m10 is None: return None
    if rsi >= 75: return "OVERBOUGHT"
    if c24 is not None and c24 <= -8.0 and p < m5: return "FALLING KNIFE"
    d, _ = coin_verdict(x, c24)
    return "STRONG SELL" if d == "STRONG SELL" else "SELL" if d == "SELL" else None

def verdict_block(sym, t=None):
    """Fail closed when the configured verdict safety check cannot be completed."""
    if not VERDICT_BLOCK: return None
    try:
        x = entry_timing(sym, t)
        if not isinstance(x, dict) or not x.get("price") or x.get("rsi") is None:
            return "DATA UNAVAILABLE"
        return verdict_flag(x, x.get("change24"))
    except Exception as e:
        note_error("verdict_gate", e)
        return "DATA UNAVAILABLE"

def verdict_exit_pass():
    """Sell automatic positions whose verdict turned SELL / FALLING KNIFE / OVERBOUGHT. Manual positions are yours: never sold by this."""
    if not VERDICT_EXIT or time.time() - STATE.get("vexit_at", 0) < 120: return
    STATE["vexit_at"] = time.time()
    for p in get_positions():
        try:
            if (p.get("kind") or "pullback") == "manual": continue
            if time.time() - int(p.get("opened_at") or 0) < VERDICT_EXIT_MIN_MIN * 60: continue
            x = entry_timing(p["symbol"], None, force=True); fl = verdict_flag(x, x.get("change24"))
            if fl and fl != "OVERBOUGHT":        # overbought = a winner running hot: the trailing stop handles it, it is not sold early
                send_alert(f"🧭 VERDICT EXIT: {p['symbol']} is now {fl} (RSI {x['rsi']:.0f}, 24H {x['change24']:+.1f}%). Selling.", layer="alert")
                exit_position(p, 0, f"VERDICT EXIT ({fl})")
        except Exception as e: log(f"verdict exit {p.get('symbol')}: {str(e)[:80]}")

def _new_gate(sym, t):
    """Light safety checks for the two newer strategies (the pullback RSI/trend gates do not fit them)."""
    base = sym.split('/')[0]
    if is_untradable(sym): return False
    _ts = top_token_set()
    if _ts is not None and base not in _ts: return False
    vol = t.get('quoteVolume'); bid, ask = t.get('bid'), t.get('ask')
    if not vol or vol < MIN_VOLUME_USDT: return False
    if not bid or not ask or float(ask) < float(bid) or (float(ask) - float(bid)) / float(ask) * 100 > GATE_MAX_SPREAD_PCT: return False
    if cooldown_left(sym) > 0: return False
    return not verdict_block(sym, t)

def _breakout_signal(o1h):
    """Last CLOSED 1h candle closed above the highest high of the 24 candles before it, on at least 2x the average volume, RSI 55-72."""
    if len(o1h) < 40: return None
    c = o1h[-1]; prev = o1h[-25:-1]; hist = o1h[-45:-1]
    level = max(float(x[2]) for x in prev); close = float(c[4])
    avg_v = sum(float(x[5]) for x in hist) / max(1, len(hist))
    rsi = rsi_wilder([float(x[4]) for x in o1h])
    if close <= level or avg_v <= 0 or float(c[5]) < 2.0 * avg_v or rsi is None or not (55 <= rsi <= 72): return None
    return {"level": level, "vol_x": float(c[5]) / avg_v, "rsi": rsi}

def _bounce_signal(o1h, sym):
    """1h RSI at 30 or lower, last closed candle green (the bounce has started), and the DAILY chart still above its MA50."""
    if len(o1h) < 30: return None
    closes = [float(x[4]) for x in o1h]; rsi = rsi_wilder(closes)
    if rsi is None: return None
    recent = [rsi_wilder(closes[:len(closes) - k]) for k in (1, 2, 3)]
    if not (min([rsi] + [x for x in recent if x is not None]) <= 30 and rsi < 45): return None
    last = o1h[-1]
    if float(last[4]) <= float(last[1]): return None
    d = [float(c[4]) for c in _closed_ohlcv(exchange.fetch_ohlcv(sym, '1d', limit=60), '1d') if c and c[4] is not None]
    if len(d) < 50 or d[-1] <= sum(d[-50:]) / 50: return None
    return {"rsi": rsi, "low": min(float(x[3]) for x in o1h[-7:-1]), "ma10": sum(closes[-10:]) / 10}

def _open_new_kind(sym, price, sl, tp1, trail, kind, count_key, count, head, detail):
    # Every automatic strategy shares the six-stage qualification; unknown data blocks entry.
    qready, qreason = qualification_gate(sym, kind)
    if not qready:
        _scan_note("ns_entry", f"{sym} awaiting six-stage qualification: {qreason[:120]}")
        return False
    # Keep the DCA trigger (-4%) safely ahead of the exchange stop (at least -6%).
    sl = min(float(sl), float(price) * (1 - DCA_MIN_STOP_PCT / 100.0))
    sl_pct = (price - sl) / price * 100; tp_pct = (tp1 - price) / price * 100
    btc_down = bool(STATE.get("btc_blocked"))
    with EXEC_LOCK:
        # All breakout, bounce, verdict and generated-strategy orders pass one final shared gate.
        # Revalidate the six-stage verdict immediately before an order; stale BUY verdicts are revoked.
        qready, qreason = qualification_gate(sym, kind + "-final")
        if not qready:
            _scan_note("ns_entry", f"blocked {sym}: qualification not current ({qreason[:100]})")
            return False
        if not regime_allows(kind) or not plan_allows(kind):
            _scan_note("ns_entry", f"blocked {sym}: {kind} not permitted by strategy/regime controls")
            return False
        if not trading_allowed() or any(p["symbol"] == sym for p in get_positions()) or len(get_positions()) >= MAX_OPEN_POSITIONS: return False
        bot_health, _, _ = health_scores()
        if bot_health < ENTRY_HEALTH_FLOOR: return False
        free_now = float((exchange.fetch_balance().get("free") or {}).get("USDT", 0) or 0)
        spend = default_trade_budget(free_now, position_size_momentum(sl_pct, btc_down=btc_down), bot_reserve_room(free_now))
        if spend < MIN_TRADE_USDT: return False
        try: o = place_market_buy(sym, spend, minimum_gross=MIN_TRADE_USDT, automatic_route="strategy")
        except UntradableError as e: send_alert(f"🚫 SKIPPED {sym}: {e}", layer="alert"); return False
        px, filled, fee = fill_info(o, sym, spend / price)
        qty = max(0.0, filled - fee)
        if qty <= 0: return False
        entry_fee_usdt, fee_estimated = order_fee_usdt(o, sym, px, filled, with_meta=True)
        # Keep the strategy's stop/target percentages intact after market-order slippage.
        sl_pct = max(0.0, (price - sl) / price * 100) if price > 0 else 0.0
        tp_pct = max(0.0, (tp1 - price) / price * 100) if price > 0 else 0.0
        sl = px * (1 - sl_pct / 100)
        tp1 = px * (1 + tp_pct / 100) if tp_pct > 0 else None
        add_position(sym, px, qty, sl, tp1_price=tp1, trail_pct=trail, kind=kind, entry_fee_usdt=entry_fee_usdt, entry_fee_estimated=fee_estimated)
        sid = bool(ensure_stop(next((p for p in get_positions() if p["symbol"] == sym), {"symbol": sym, "quantity": qty, "stop_loss": sl})))
        kv_set(count_key, count + 1)
    kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600)
    send_alert(f"{head}: {sym}\nSpent ${_spent(o, spend):.2f} (fee included) @ {px:.6g}\n{detail}\n"
               f"Stop {sl:.6g} (−{sl_pct:.2f}%) | Trail {trail:g}% from the highest price (bot-managed) | {'✅ verified' if sid else '⚠️ pending'}", layer="alert")
    return True

def scan_new_strategies():
    """One round for Breakout and Oversold-bounce. Runs every NEWSTRAT_SCAN_SECONDS inside the scan cycle."""
    if not (STRATEGY_BREAKOUT or STRATEGY_BOUNCE or STRATEGY_VERDICT or STRATEGY_COUNCIL): return
    if time.time() - STATE.get("newstrat_last", 0) < NEWSTRAT_SCAN_SECONDS: return
    STATE["newstrat_last"] = time.time()
    # Discovery continues through pause, position limits and BTC safety; these only block order execution.
    btc_clear = btc_ok()
    kb, kn = f"brk_count:{today()}", f"bnc_count:{today()}"
    try: cb = int(kv_get(kb, 0) or 0); cn = int(kv_get(kn, 0) or 0)
    except Exception: cb = cn = 0
    kv_, cv = f"vb_count:{today()}", 0
    try: cv = int(kv_get(kv_, 0) or 0)
    except Exception: cv = 0
    # Signal discovery is not suppressed by trading pause, market regime or daily execution caps.
    do_b = STRATEGY_BREAKOUT; do_n = STRATEGY_BOUNCE
    do_v = STRATEGY_VERDICT
    cg = {}
    for q in plan_gens():
        try: cg[q["id"]] = int(kv_get(f"g_count:{today()}:{q['id']}", 0) or 0)
        except Exception: cg[q["id"]] = 0
    gspecs = list(plan_gens())
    if not (do_b or do_n or do_v or gspecs): _scan_note("ns", "daily limit used"); return
    held = {p["symbol"] for p in get_positions()}
    uni = sorted([r for r in token_universe() if r[2] >= MIN_VOLUME_USDT and f"{r[0]}/USDT" not in held], key=lambda r: -r[2])[:NEWSTRAT_CANDIDATES]
    top_vol = uni[min(39, len(uni) - 1)][2] if uni else 0          # the verdict check only looks at the 40 most traded coins
    def look(r):
        sym = f"{r[0]}/USDT"
        try:
            o1h = _closed_ohlcv(exchange.fetch_ohlcv(sym, '1h', limit=60), '1h')
            b = _breakout_signal(o1h) if do_b else None
            n = None if b else (_bounce_signal(o1h, sym) if do_n else None)
            v = g = None
            if not (b or n) and (do_v or gspecs) and r[2] >= top_vol:
                x = entry_timing(sym, {"last": r[3], "percentage": r[1]})
                if do_v and coin_verdict(x, r[1])[0] in ("BUY", "STRONG BUY") and not verdict_flag(x, r[1]): v = {"rsi": x["rsi"], "ma5": x["ma5"], "ma10": x["ma10"]}
                elif gspecs and not verdict_flag(x, r[1]):
                    for q in gspecs:
                        if spec_match(q, x, o1h, r[1]): g = q; break
            return (sym, o1h, b, n, v, g) if (b or n or v or g) else None
        except Exception: return None
    hits = [x for x in scan_map(look, uni) if x]
    _scan_note("ns", f"checked {len(uni)} coins · {len(hits)} signal(s)")
    for sym, o1h, b, n, v, g in hits:
        if (b and _daycap(cb)) or (n and _daycap(cn)) or (v and _daycap(cv)) or (g and _daycap(cg.get(g["id"], 0))): continue
        try:
            t = exchange.fetch_ticker(sym); price = float(t.get('last') or 0)
            if price <= 0 or not _new_gate(sym, t): continue
            _kind = "breakout" if b else "bounce" if n else "verdict" if v else "ai"
            _daily_used = _daycap(cb if b else cn if n else cv if v else cg.get(g["id"], 0))
            if _daily_used or not trading_allowed() or len(get_positions()) >= MAX_OPEN_POSITIONS: continue
            if not plan_allows(_kind) or not regime_allows(_kind) or not btc_clear: continue
            atr = _atr(o1h, 14)
            if not atr or atr <= 0: continue
            if b:
                if price > b["level"] * 1.02 or not (1.0 <= float(t.get('percentage') or 0) <= 18.0): continue       # not chasing a move that already ran
                sl = min(b["level"] - 0.5 * atr, price - 1.2 * atr); tp1 = price + 2.0 * (price - sl); trail = 2.0
                kind, ck, cnt, head = "breakout", kb, cb, "💥 BREAKOUT BUY"
                detail = f"Closed above the 24h high {b['level']:.6g} on {b['vol_x']:.1f}x volume | RSI {b['rsi']:.0f} (1h)"
            elif g:
                sl = price - g["stop_atr"] * atr; tp1 = price + g["rr"] * (price - sl); trail = g["trail"]
                kind, ck, cnt, head = "ai", f"g_count:{today()}:{g['id']}", cg.get(g["id"], 0), f"🤖 AI STRATEGY BUY ({g['name']})"
                detail = "Written by the bot today and approved by the AI vote: " + spec_text(g)
            elif v:
                sl = price - max(1.5 * atr, 0.012 * price); tp1 = price + 2.0 * (price - sl); trail = 2.0
                kind, ck, cnt, head = "verdict", kv_, cv, "🧭 VERDICT BUY"
                detail = f"Verdict BUY: uptrend building, not stretched | RSI {v['rsi']:.0f} · MA5 {v['ma5']:.6g} · MA10 {v['ma10']:.6g}"
            else:
                if float(t.get('percentage') or 0) < -12.0: continue                                              # a crash, not a dip
                sl = min(n["low"] - 0.3 * atr, price - 1.0 * atr); tp1 = max(n["ma10"], price + 1.5 * (price - sl)); trail = 1.5
                kind, ck, cnt, head = "bounce", kn, cn, "↩️ BOUNCE BUY"
                detail = f"Oversold dip (1h RSI {n['rsi']:.0f}) inside a daily uptrend, first green candle"
            sl_pct = (price - sl) / price * 100
            if sl_pct < 0.6 or sl_pct > MOMENTUM_MAX_STOP_PCT: continue
            if (tp1 - price) / price * 100 / sl_pct < 1.2: continue
            if not gate_auto(kind, sym, f"Price {price:.6g} · stop {sl_pct:.1f}% below · projected RR reference +{(tp1 - price) / price * 100:.1f}% (not an automatic sell)\n{detail}"): continue
            if _open_new_kind(sym, price, sl, tp1, trail, kind, ck, cnt, head, detail):
                _scan_note("ns", f"bought {sym} ({kind})")
                if b: cb += 1
                elif v: cv += 1
                elif g: cg[g["id"]] = cg.get(g["id"], 0) + 1
                else: cn += 1
                if len(get_positions()) >= MAX_OPEN_POSITIONS: return
        except Exception as e: log(f"new strategy buy err {sym}: {e}"); note_error("newstrat", e)

# ---------------- DAILY AI STRATEGY VOTE ----------------
STRAT_INFO = {"pullback": "buy a dip inside an uptrend (price > MA5 > MA10, RSI 45-65)", "momentum": "ride a strong trend that beats BTC (score, volume, RSI under 63)",
              "breakout": "buy a close above the 24h high on 2x volume", "bounce": "buy an oversold dip (RSI<=30) inside a daily uptrend",
              "verdict": "buy coins whose rule verdict is BUY (early uptrend, not stretched)"}
def write_strategies():
    """The bot writes today's own strategies from the market it just read: thresholds are chosen by regime (strong / mixed / weak market). Each is a bounded rule set, not code."""
    ms = STATE.get("mk_stats") or {}; up = ms.get("up", 0.5); btc_block = bool(STATE.get("btc_blocked")); sel = ms.get("SELL", 0); bu = ms.get("BUY", 0)
    if up >= 0.55 and not btc_block:
        sp = [dict(name="Trend rider", rsi=(50, 68), ma="price>ma5>ma10", min24=1.0, max24=15.0, volx=1.3, maxext=3.5, stop_atr=1.5, rr=2.5, trail=2.0),
              dict(name="Dip in uptrend", rsi=(40, 55), ma="price>ma10", min24=-2.0, max24=8.0, volx=1.0, maxext=2.0, stop_atr=1.3, rr=2.0, trail=1.5)]
    elif up >= 0.40:
        sp = [dict(name="Selective strength", rsi=(52, 64), ma="price>ma5>ma10", min24=1.0, max24=10.0, volx=1.5, maxext=2.5, stop_atr=1.3, rr=2.0, trail=1.5),
              dict(name="Quiet base", rsi=(42, 55), ma="price>ma10", min24=-1.0, max24=5.0, volx=1.2, maxext=1.5, stop_atr=1.2, rr=1.8, trail=1.5)]
    else:
        sp = [dict(name="Defensive reversal", rsi=(32, 45), ma="price>ma5", min24=-6.0, max24=3.0, volx=2.0, maxext=0.5, stop_atr=1.2, rr=1.6, trail=1.2)]
    if sel > 2 * max(1, bu):                                  # many SELL verdicts: tighter and pickier
        for q in sp: q["volx"] += 0.3; q["stop_atr"] = max(1.0, q["stop_atr"] - 0.2)
    for i, q in enumerate(sp, 1): q["id"] = f"g{i}"
    return sp

def spec_text(q):
    return (f"{q['name']}: RSI {q['rsi'][0]:g}-{q['rsi'][1]:g}, {q['ma']}, 24H {q['min24']:+g}% to {q['max24']:+g}%, volume x{q['volx']:g}, "
            f"not more than {q['maxext']:g}% above MA20, stop {q['stop_atr']:g} ATR, RR reference {q['rr']:g}x risk (not an automatic take-profit), trail {q['trail']:g}%")

def spec_match(q, x, o1h, c24):
    rsi, p, m5, m10, ext = x.get("rsi"), x.get("price"), x.get("ma5"), x.get("ma10"), x.get("extension")
    if None in (rsi, p, m5, m10) or not (q["rsi"][0] <= rsi <= q["rsi"][1]) or not (q["min24"] <= c24 <= q["max24"]): return False
    if q["ma"] == "price>ma5>ma10" and not (p > m5 > m10): return False
    if q["ma"] == "price>ma10" and not (p > m10): return False
    if q["ma"] == "price>ma5" and not (p > m5): return False
    if ext is not None and ext > q["maxext"]: return False
    v = [float(c[5]) for c in o1h if c and c[5] is not None]
    if len(v) < 24: return False
    base = sum(v[-23:-3]) / 20
    return base > 0 and (sum(v[-3:]) / 3) / base >= q["volx"]

def benched_kinds():
    """A strategy kind whose last 5+ closed trades are a net loss is benched for the day, whatever the AIs vote. Results beat opinions."""
    out = {}
    try:
        c = conn()
        for k in ("pullback", "momentum", "breakout", "bounce", "verdict", "ai"):
            rows = [r[0] for r in c.execute("SELECT pnl FROM trades WHERE kind=? ORDER BY ts DESC LIMIT 10", (k,)).fetchall()]
            if len(rows) >= 5 and sum(rows) < 0: out[k] = round(sum(rows), 2)
        c.close()
    except Exception as _e: _swallow(_e)
    return out

def plan_gens():
    p = plan_today() if STRATEGY_COUNCIL else None
    return list(((p or {}).get("gen") or {}).values())

def plan_today():
    try: return json.loads(kv_get("plan:" + today(), "") or "null")
    except Exception: return None

def plan_allows(kind):
    """False only when today's AI vote exists and the strategy did not get 2 of 3 BUY votes."""
    if not STRATEGY_COUNCIL: return True
    p = plan_today()
    return True if not p else kind in (p.get("on") or [])

def market_summary():
    uni = token_universe() or []; up = sum(1 for r in uni if r[1] > 0); pcts = sorted(r[1] for r in uni)
    L = [f"Coins tracked {len(uni)}; {up} up / {len(uni) - up} down in 24h; median 24H {pcts[len(pcts) // 2]:+.1f}%" if pcts else "no coin data"]
    ms = {"up": (up / len(uni)) if uni else 0.5, "med": pcts[len(pcts) // 2] if pcts else 0.0}; STATE["mk_stats"] = ms
    try:
        tm = _timed(sorted(uni, key=lambda r: -r[2]), 80, 40); cnt = {"STRONG BUY": 0, "BUY": 0, "SELL": 0, "STRONG SELL": 0, "WATCH": 0}
        for b, p, c, r, e, lab, v in tm:
            d, _ = coin_verdict((_MA_LAST.get(b) or (0, {}))[1], c)
            if d: cnt[d] += 1
        ms.update(cnt); L.append(f"Verdicts on the 80 most traded coins: " + ", ".join(f"{k} {v}" for k, v in cnt.items()))
    except Exception as _e: _swallow(_e)
    bt = STATE.get("btc"); L.append("BTC: " + (f"RSI {bt[0]:.0f}, 1h {bt[1]:+.1f}%, filter {'BLOCKING' if STATE.get('btc_blocked') else 'ok'}" if bt else "no data"))
    L.append("Bot track record: " + performance_brief()); L.append("Lessons: " + lessons_brief())
    return "\n".join(L)

PREVOTE_FIX_WAIT = _eint("PREVOTE_FIX_WAIT", "90")
def build_plan():
    """The bot reads the market, lists its strategies, and 3 AIs each vote BUY (use today) or NO. 2 of 3 BUY votes switch a strategy on for the day."""
    STATE["plan_try"] = time.time()
    try:                                                     # every AI is repaired to its best state BEFORE it is asked to vote
        box = {}
        def _fix():
            try: box["r"] = repair_all(True)
            except Exception as e: log(f"pre-vote repair: {str(e)[:80]}")
        th = threading.Thread(target=_fix, daemon=True); th.start(); th.join(PREVOTE_FIX_WAIT)
        if box.get("r"): _report_repairs(box["r"]); STATE["last_fixai"] = time.time()
    except Exception as e: log(f"pre-vote repair: {str(e)[:80]}")
    voices = chat_voices()
    if len(voices) < 2: log("strategy vote: fewer than 2 AIs available"); return None
    summary = market_summary(); gens = write_strategies()
    allk = dict(STRAT_INFO); allk.update({q["id"]: "NEW today, written by the bot for this market: " + spec_text(q) for q in gens})
    prompt = ("You advise a small long-only spot crypto bot (no leverage). Below is today's market and the bot's strategies. For EACH strategy answer BUY if the bot should use it for automatic buying TODAY, "
              "otherwise NO. Judge from the market data and the bot's own track record; be selective, a wrong strategy loses money.\n"
              "Reply with ONLY JSON: {" + ", ".join(f'"{k}":"BUY|NO"' for k in allk) + ', "reason":"max 25 words"}\n\nMARKET\n' + summary + "\n\nSTRATEGIES\n" + "\n".join(f"- {k}: {v}" for k, v in allk.items()))
    msgs = [{"role": "system", "content": "You are a careful quantitative trading risk advisor. Answer only with the JSON asked for."}, {"role": "user", "content": prompt}]
    res = {}
    def ask(nm, f):
        try: d = _json_obj(f(msgs)); res[nm] = d if isinstance(d, dict) else None
        except Exception as e: log(f"strategy vote {nm}: {str(e)[:70]}"); res[nm] = None
    ths = [threading.Thread(target=ask, args=(nm, f), daemon=True) for nm, f in voices]
    for t in ths: t.start()
    for t in ths: t.join(60)
    got = {k: v for k, v in res.items() if v}
    if len(got) < 2: log(f"strategy vote: only {len(got)} AI(s) answered"); return None
    on, tally = [], {}
    for k in allk:
        yes = sum(1 for d in got.values() if str(d.get(k, "")).upper().startswith("BUY")); tally[k] = yes
        if yes * 2 > len(got): on.append(k)                       # 2 of 3 (or 2 of 2)
    bench = benched_kinds()
    on = [k for k in on if k not in bench and not (k.startswith("g") and k[1:].isdigit() and "ai" in bench)]
    gen = {q["id"]: q for q in gens if q["id"] in on}
    plan = {"day": today(), "on": [k for k in on if k in STRAT_INFO], "gen": gen, "all_gen": gens, "tally": tally, "n": len(got), "bench": bench, "why": {nm.split(" ", 1)[-1][:14]: str(d.get("reason", ""))[:90] for nm, d in got.items()}, "t": time.time()}
    kv_set("plan:" + today(), json.dumps(plan)); send_alert(plan_text(plan), layer="alert"); return plan

def plan_text(p=None):
    p = p or plan_today()
    if not STRATEGY_COUNCIL: return "🗳 Daily AI strategy vote is OFF (Settings). Every strategy that is switched on may buy."
    if not p: return "🗳 No strategy vote for today yet. It runs after the daily reset (needs 2 AIs)."
    L = [f"🗳 TODAY'S STRATEGIES ({p['day']}) — {p['n']} AIs voted, 2 BUY votes needed", "━━━━━━━━━━"]
    for k in STRAT_INFO: L.append(f"{'✅ ON ' if k in p['on'] else '⛔ OFF'} {k.capitalize()} — {p['tally'].get(k, 0)}/{p['n']} BUY")
    for q in p.get("all_gen") or []: L.append(f"{'✅ ON ' if q['id'] in (p.get('gen') or {}) else '⛔ OFF'} 🤖 {spec_text(q)} — {p['tally'].get(q['id'], 0)}/{p['n']} BUY")
    for k, v in (p.get("bench") or {}).items(): L.append(f"🪑 {k.capitalize()} benched today: its last trades lost ${abs(v):.2f} net, whatever the AIs voted")
    for nm, r in (p.get("why") or {}).items(): L.append(f"• {nm}: {r}")
    L.append("Strategies also need their own switch ON in Settings. The vote is renewed every day.")
    return "\n".join(L)

# ---------------- EXISTING COINS ----------------
_TICKS = {"t": 0, "d": {}}
def _is_ui(): return getattr(_L, "ctx", None) in ("out", "chat")
def tickers_cached(ttl=15, force=False):
    if force or time.time() - _TICKS["t"] > ttl:
        _TICKS["d"] = exchange.fetch_tickers(); _TICKS["t"] = time.time()
    return _TICKS["d"]

def held_coins(bal=None, min_value=1.0):
    out = []
    totals = (bal or exchange.fetch_balance()).get('total', {})
    tk = {}
    if _is_ui():
        try: tk = tickers_cached()
        except Exception: tk = {}
    for coin, amount in totals.items():
        if not amount or amount <= 0 or coin in STABLES or coin.upper() in EXCLUDE_COINS or is_stock_token(coin): continue
        sym = f"{coin}/USDT"
        if sym not in exchange.markets: continue
        try: price = (tk.get(sym) or {}).get('last') or exchange.fetch_ticker(sym)['last']
        except Exception: continue
        if amount * price >= max(0.0, float(min_value)): out.append((sym, coin, float(amount), price))
    return out

def _bitget_private_call(names, params=None):
    """Allow only Bitget's three dedicated BGB-conversion endpoints through Paper Mode."""
    allowed = {
        "privateConvertGetV2ConvertBgbConvertCoinList",
        "private_convert_get_v2_convert_bgb_convert_coin_list",
        "privateConvertPostV2ConvertBgbConvert",
        "private_convert_post_v2_convert_bgb_convert",
        "privateConvertGetV2ConvertBgbConvertRecords",
        "private_convert_get_v2_convert_bgb_convert_records",
    }
    for name in names:
        if name not in allowed:
            continue
        fn = getattr(REAL, name, None)
        if callable(fn):
            return fn(params or {})
    raise RuntimeError("Your installed CCXT version does not expose Bitget's BGB-convert API; update ccxt and redeploy.")

def bgb_convert_eligible():
    """Read Bitget's authoritative small-balance conversion list (Classic Spot account)."""
    response = _bitget_private_call(
        ("privateConvertGetV2ConvertBgbConvertCoinList", "private_convert_get_v2_convert_bgb_convert_coin_list")
    ) or {}
    if str(response.get("code", "00000")) != "00000":
        raise RuntimeError(str(response.get("msg") or response.get("code") or "Bitget rejected the eligibility request"))
    data = response.get("data") or {}
    rows = data.get("coinList", []) if isinstance(data, dict) else data
    if not isinstance(rows, list):
        raise RuntimeError("Bitget returned an unexpected BGB conversion list.")
    active = {str(x.get("symbol", "")).split("/")[0].upper() for x in get_positions() if x.get("symbol")}
    eligible, skipped = [], []
    for row in rows:
        if not isinstance(row, dict): continue
        coin = str(row.get("coin") or "").upper()
        if not coin or coin == "BGB" or coin in STABLES: continue  # stablecoins and BGB are never dust-conversion inputs
        if coin in active:
            skipped.append(coin); continue  # do not invalidate an open bot-managed position or its protective stop
        try: available = float(row.get("available") or 0)
        except Exception: available = 0.0
        if available <= 0: continue
        try: est = float(row.get("bgbEstAmount") or 0)
        except Exception: est = 0.0
        fee_rows = row.get("feeDetail") or []
        fee_rate = None
        if isinstance(fee_rows, list) and fee_rows:
            try: fee_rate = float(fee_rows[0].get("feeRate")) * 100
            except Exception: pass
        eligible.append({"coin": coin, "available": available, "bgb_est": est, "fee_pct": fee_rate})
    return eligible, skipped

def _bgb_dust_preview(pending, mid=None):
    rows = pending.get("rows") or []
    skipped = pending.get("skipped") or []
    selected = bool(pending.get("selected"))
    lines = ["🪙 CONVERT SMALL BALANCES TO BGB", "━━━━━━━━━━━━━━━━", "Bitget-eligible assets:"]
    for x in rows[:30]:
        fee = f" · fee {x['fee_pct']:.2f}%" if x["fee_pct"] is not None else ""
        lines.append(f"• {x['coin']}: {x['available']:.8g} → ~{x['bgb_est']:.8g} BGB{fee}")
    if len(rows) > 30: lines.append(f"…and {len(rows)-30} more eligible assets")
    lines += ["", f"Total eligible assets: {len(rows)}",
              ("☑️ All eligible coins selected for this one-time conversion." if selected else "☐ Select all eligible coins to prepare a one-time conversion."),
              "Conversion is final and cannot be reversed. Bitget calculates the live BGB amount at execution."]
    if skipped: lines.append("\nSkipped active bot positions: " + ", ".join(skipped))
    select_label = "☑️ All coins selected" if selected else "☐ Select all eligible coins"
    show("\n".join(lines), inline([[ (select_label, "du:all") ],
         [ ("✅ Confirm one-time conversion", "du:confirm") ],
         [ ("🔄 Refresh", "a:dust"), ("✖ Cancel", "du:cancel") ]]), None, mid)

def bgb_dust_screen(mid=None):
    try:
        rows, skipped = bgb_convert_eligible()
        if not rows:
            msg = "🪙 CONVERT SMALL BALANCES TO BGB\n\nBitget reports no eligible small balances right now."
            if skipped: msg += "\nSkipped active bot positions: " + ", ".join(skipped)
            show(msg, inline([[ ("🔄 Refresh", "a:dust"), ("🛠 Tools", "m:tool") ]]), None, mid); return
        pending = {"coins": [x["coin"] for x in rows], "rows": rows, "skipped": skipped,
                   "selected": False, "time": time.time()}
        STATE["bgb_dust_pending"] = pending
        _bgb_dust_preview(pending, mid)
    except Exception as e:
        msg = str(e)
        if any(k in msg.lower() for k in ("permission", "access", "api key", "unauthorized", "forbidden")):
            msg += "\nCheck that the Bitget API key has the required Spot/Convert trading permission; do not enable withdrawals for this feature."
        show("❌ Could not load Bitget's eligible dust list.\n" + msg[:700], inline([[ ("🔄 Retry", "a:dust"), ("🛠 Tools", "m:tool") ]]), None, mid)

def _bgb_conversion_record(order_id):
    """Read Bitget's BGB conversion record for an order; return its status or None."""
    response = _bitget_private_call(
        ("privateConvertGetV2ConvertBgbConvertRecords", "private_convert_get_v2_convert_bgb_convert_records"),
        {"orderId": str(order_id)}
    ) or {}
    if str(response.get("code", "00000")) != "00000":
        raise RuntimeError(str(response.get("msg") or response.get("code") or "Bitget history lookup failed"))
    data = response.get("data") or []
    records = data if isinstance(data, list) else data.get("list", []) if isinstance(data, dict) else []
    for record in records:
        if isinstance(record, dict) and str(record.get("orderId", "")) == str(order_id):
            return str(record.get("status") or "").lower() or None
    return None

def _bgb_refresh_wallet():
    """Refresh live balance cache and holdings inventory after Bitget confirms a conversion."""
    try:
        bal = REAL.fetch_balance() or {}
        free = float((bal.get("free") or {}).get("USDT", 0) or 0)
        total_usdt = float((bal.get("total") or {}).get("USDT", free) or 0)
        coin_value = sum(amount * price for _, _, amount, price in held_coins(bal))
        total = total_usdt + coin_value
        rate = _NGN.get("r")
        _LB["s"] = f"💰 ${total:,.2f}" + (f" (₦{total * rate:,.0f})" if rate else "") + f" · Cash ${free:,.2f}"
        _LB["t"] = time.time()
        _live_inventory_poll()
        return True
    except Exception as refresh_error:
        log(f"BGB conversion confirmed; wallet refresh pending: {str(refresh_error)[:140]}")
        return False


def bgb_convert_sold_dust(coins):
    """In Live Mode, convert only Bitget-eligible dust belonging to coins just sold."""
    if PAPER.get("on") or not coins:
        return
    requested = {str(c).upper().split("/")[0] for c in coins if c}
    if not requested:
        return
    try:
        eligible, _ = bgb_convert_eligible()
        selected = [x for x in eligible if x.get("coin") in requested]
        did_confirm = False
        for item in selected:
            coin = item["coin"]
            try:
                response = _bitget_private_call(
                    ("privateConvertPostV2ConvertBgbConvert", "private_convert_post_v2_convert_bgb_convert"),
                    {"coinList": [coin]}
                ) or {}
                if str(response.get("code", "00000")) != "00000":
                    log(f"automatic BGB dust conversion rejected for {coin}: {response.get('msg') or response.get('code')}")
                    continue
                data = response.get("data") or {}
                orders = data.get("orderList", []) if isinstance(data, dict) else []
                order = next((x for x in orders if isinstance(x, dict) and str(x.get("coin", "")).upper() == coin), None)
                order_id = order.get("orderId") if order else None
                if not order_id:
                    log(f"automatic BGB dust conversion accepted for {coin}, but Bitget returned no order ID")
                    continue
                try:
                    status = _bgb_conversion_record(order_id)
                except Exception as history_error:
                    log(f"automatic BGB dust conversion history pending for {coin} order {order_id}: {history_error}")
                    continue
                if status == "success":
                    did_confirm = True
                    send_alert(f"🪙 Automatically converted sold-coin dust: {coin} → BGB.", layer="alert")
                else:
                    log(f"automatic BGB dust conversion for {coin} order {order_id} not yet confirmed: {status or 'pending'}")
            except Exception as coin_error:
                log(f"automatic BGB dust conversion failed for {coin}: {coin_error}")
            time.sleep(0.12)
        if did_confirm:
            _bgb_refresh_wallet()
    except Exception as e:
        log(f"automatic BGB dust eligibility check failed: {e}")

def bgb_dust_convert(mid=None):
    pending = STATE.get("bgb_dust_pending") or {}
    coins = pending.get("coins") or []
    if not pending.get("selected"):
        show("☐ Select all eligible coins first. No conversion has been submitted.", inline([[ ("☐ Select all eligible coins", "du:all") ], [ ("✖ Cancel", "du:cancel") ]]), None, mid); return
    if not coins or time.time() - float(pending.get("time", 0)) > 300:
        STATE.pop("bgb_dust_pending", None)
        show("⌛ The conversion preview expired. Refresh the eligible list before confirming.", inline([[ ("🪙 Refresh dust list", "a:dust") ]]), None, mid); return
    confirmed, pending_orders, failed = [], [], []
    try:
        with EXEC_LOCK:
            fresh, _ = bgb_convert_eligible()
            fresh_coins = {x["coin"] for x in fresh}
            selected = [c for c in coins if c in fresh_coins]
            if not selected:
                STATE.pop("bgb_dust_pending", None)
                show("No previewed assets remain eligible. Refresh the list.", inline([[ ("🔄 Refresh", "a:dust") ]]), None, mid); return
            # Submit one coin per request: Bitget rejected the previous multi-coin
            # coinList with 400172 (coinList list size invalid).
            for coin in selected:
                try:
                    response = _bitget_private_call(
                        ("privateConvertPostV2ConvertBgbConvert", "private_convert_post_v2_convert_bgb_convert"),
                        {"coinList": [coin]}
                    ) or {}
                    if str(response.get("code", "00000")) != "00000":
                        failed.append(f"{coin}: {response.get('msg') or response.get('code')}")
                        continue
                    data = response.get("data") or {}
                    orders = data.get("orderList", []) if isinstance(data, dict) else []
                    order = next((x for x in orders if isinstance(x, dict) and str(x.get("coin", "")).upper() == coin), None)
                    order_id = order.get("orderId") if order else None
                    if not order_id:
                        pending_orders.append(f"{coin}: accepted, but Bitget returned no order ID")
                        continue
                    try:
                        status = _bgb_conversion_record(order_id)
                    except Exception as history_error:
                        pending_orders.append(f"{coin}: order {order_id} accepted; history check failed ({str(history_error)[:100]})")
                        continue
                    if status == "success":
                        confirmed.append(coin)
                    elif status:
                        pending_orders.append(f"{coin}: order {order_id} status {status}")
                    else:
                        pending_orders.append(f"{coin}: order {order_id} accepted; completion not yet confirmed")
                except Exception as coin_error:
                    failed.append(f"{coin}: {str(coin_error)[:140]}")
                time.sleep(0.12)
        STATE.pop("bgb_dust_pending", None)
        wallet_refreshed = _bgb_refresh_wallet() if confirmed else None
        lines = ["🪙 BGB CONVERSION RESULTS"]
        if confirmed: lines.append("✅ Confirmed successful: " + ", ".join(confirmed))
        if pending_orders: lines.append("⏳ Accepted / awaiting confirmation: " + "; ".join(pending_orders))
        if failed: lines.append("❌ Failed: " + "; ".join(failed))
        if not confirmed and not pending_orders and not failed:
            lines.append("No conversion was confirmed by Bitget.")
        lines.append("Only assets with a successful Bitget conversion-history status are reported as successful. Check Bitget history before retrying pending orders.")
        if confirmed:
            lines.append("🔄 Live wallet and Holdings inventory refreshed." if wallet_refreshed else "⚠️ Conversion confirmed; wallet refresh is pending. Refresh Holdings shortly.")
        show("\n".join(lines), inline([[ ("💼 Holdings", "pf:r"), ("🪙 Refresh dust list", "a:dust") ], [ ("🛠 Tools", "m:tool") ]]), None, mid)
    except Exception as e:
        show("❌ BGB conversion could not be completed: " + str(e)[:400] + "\nNo success is assumed; check Bitget conversion history before retrying.", inline([[ ("🔄 Refresh eligible list", "a:dust"), ("🛠 Tools", "m:tool") ]]), None, mid)

def sell_existing_coins():
    with EXEC_LOCK:
        return _sell_existing_coins_locked()

def _sell_existing_coins_locked():
    try:
        sold, failed = [], []
        for sym, coin, amount, price in held_coins():
            try:
                px, filled = market_sell(sym, amount)
                if px is None: failed.append(coin); continue
                remove_position(sym, "sold"); bgb_convert_sold_dust([coin]); sold.append(f"{coin} (~${filled*px:.2f})")
            except Exception as e: failed.append(coin); log(f"sell existing err {coin}: {e}")
        if sold: send_alert("🔴 SOLD COINS:\n" + ", ".join(sold), layer="alert")
        if failed: send_alert("⚠️ Could not sell: " + ", ".join(failed), layer="alert")
    except Exception as e: send_alert(f"⚠️ Sell error: {str(e)[:100]}")

def adopt_untracked():
    with EXEC_LOCK:
        return _adopt_untracked_locked()

def _adopt_untracked_locked():
    try:
        tracked = {p['symbol'] for p in get_positions()}; adopted = []
        for sym, coin, amount, price in held_coins():
            if sym in tracked: continue
            entry = price
            try:
                buys = [t for t in exchange.fetch_my_trades(sym, limit=50) if t['side'] == 'buy']
                need, cost = amount, 0.0
                for t in reversed(buys):
                    q = min(need, t['amount']); cost += q * t['price']; need -= q
                    if need <= 1e-12: break
                if need <= amount * 0.05 and amount - need > 0: entry = cost / (amount - need)
            except Exception as _e: _swallow(_e)
            sl = min(entry, price) * (1 - STOP_LOSS_PCT / 100)
            add_position(sym, entry, amount, sl, kind="adopted"); ensure_stop(next((p for p in get_positions() if p["symbol"] == sym), {"symbol": sym, "quantity": amount, "stop_loss": sl})); adopted.append(f"{coin}@{entry:.6g}")
        if adopted: send_alert("🔄 Now tracking with a stop: " + ", ".join(adopted), layer="alert")
    except Exception as e: log(f"adopt err {e}")

def sell_all_positions():
    n = 0
    for p in get_positions():
        try: exit_position(p, 0, "SELL ALL"); n += 1
        except Exception as e: log(f"sellall err {e}")
    send_alert(f"Done. Sold {n} tracked position(s).", layer="alert")

def do_break():
    global BOT_PAUSED
    with EXEC_LOCK:
        BOT_PAUSED = True; kv_set("bot_paused", "1"); sell_all_positions(); sell_existing_coins()
        send_alert("🛑 BREAK on: everything sold, buying paused.", layer="alert")

# ---------------- SCREENS ----------------
_VC = {}
def verdict(sym):
    c = _VC.get(sym)
    if c and _is_ui() and time.time() - c[0] < 90: return c[1]
    r = _verdict_raw(sym)
    if _is_ui() and r[1] is not None: _VC[sym] = (time.time(), r)
    return r

def _verdict_raw(sym):
    try:
        closes = [x[4] for x in _closed_ohlcv(exchange.fetch_ohlcv(sym, '1h', limit=40), '1h')]
        price = closes[-1]; ma5 = sum(closes[-5:]) / 5; ma10 = sum(closes[-10:]) / 10; rsi = rsi_wilder(closes)
        if price < ma5 < ma10 or (rsi is not None and rsi < 40): return "SELL", rsi
        return "HOLD", rsi
    except Exception: return "HOLD", None

_NGN = {"t": 0, "r": None}
def ngn_rate():
    """USD->NGN (USDT ~ USD). Cached 10 min; keeps the last good rate if the lookup fails; None if never fetched."""
    if _NGN["r"] and time.time() - _NGN["t"] < 600: return _NGN["r"]
    for url, pick in (("https://open.er-api.com/v6/latest/USD", lambda j: j["rates"]["NGN"]), ("https://api.exchangerate-api.com/v4/latest/USD", lambda j: j["rates"]["NGN"])):
        try:
            r = float(pick(requests.get(url, timeout=6).json()))
            if r > 0: _NGN["r"] = r; _NGN["t"] = time.time(); return r
        except Exception: continue
    return _NGN["r"]

def _ngn(v, r, signed=False):
    return "" if not r else f" (₦{v*r:+,.0f})" if signed else f" (₦{v*r:,.0f})"

_ATHATL_CACHE = {}
_ATHATL_META = {}
_ATHATL_LOCK = threading.Lock()
_ATHATL_TTL = 86400
_CG_COIN_CACHE = {}
_CG_DATA_LOCK = threading.Lock()

def _coingecko_ath_atl(sym, live_price=None):
    """Resolve an exact ticker-symbol match on CoinGecko and validate it against Bitget price."""
    base = str(sym).split("/")[0].upper()
    now = time.time()
    cached = _CG_COIN_CACHE.get(base)
    if cached and now - cached[0] < (_ATHATL_TTL if cached[1] else 300): return cached[1]
    if not cg_ready(): return None
    try:
        with _CG_DATA_LOCK:
            r = requests.get("https://api.coingecko.com/api/v3/search", params={"query": base}, timeout=8)
            if r.status_code == 429: cg_hit(r); return None
            r.raise_for_status()
            rows = [x for x in (r.json().get("coins") or []) if str(x.get("symbol", "")).upper() == base]
            rows.sort(key=lambda x: int(x.get("market_cap_rank") or 10**9))
            for coin in rows[:3]:
                cid = coin.get("id")
                if not cid: continue
                d = requests.get(f"https://api.coingecko.com/api/v3/coins/{cid}", params={
                    "localization": "false", "tickers": "false", "market_data": "true",
                    "community_data": "false", "developer_data": "false", "sparkline": "false"}, timeout=10)
                if d.status_code == 429: cg_hit(d); return None
                d.raise_for_status()
                j = d.json(); md = j.get("market_data") or {}
                prices = md.get("current_price") or {}
                cg_price = float(prices.get("usd") or 0)
                if live_price and cg_price and not (0.5 <= cg_price / float(live_price) <= 2.0):
                    continue
                ath = float((md.get("ath") or {}).get("usd") or 0)
                atl = float((md.get("atl") or {}).get("usd") or 0)
                if ath > 0 and atl > 0 and atl <= ath:
                    updated = j.get("last_updated") or md.get("last_updated") or "CoinGecko response time"
                    result = (ath, atl, updated)
                    _CG_COIN_CACHE[base] = (now, result)
                    return result
    except Exception as e:
        log(f"CoinGecko ATH/ATL {base}: {str(e)[:90]}")
    _CG_COIN_CACHE[base] = (now, None)
    return None

def ath_atl(sym):
    """Return validated ATH/ATL from Bitget first, then CoinGecko; cache values and source metadata."""
    now = time.time()
    with _ATHATL_LOCK:
        cached = _ATHATL_CACHE.get(sym)
        if cached and now - cached[0] < cached[2]: return cached[1]
    ath = atl = None
    source_parts = []
    try:
        ticker = exchange.fetch_ticker(sym) or {}; info = ticker.get("info") or {}
        for key in ("ath", "allTimeHigh", "all_time_high", "highestPriceAllTime", "maxPriceAllTime"):
            try:
                value = float(info.get(key) or ticker.get(key) or 0)
                if value > 0: ath = value; source_parts.append("Bitget ticker ATH"); break
            except Exception as _e: _swallow(_e)
        for key in ("atl", "allTimeLow", "all_time_low", "lowestPriceAllTime", "minPriceAllTime"):
            try:
                value = float(info.get(key) or ticker.get(key) or 0)
                if value > 0: atl = value; source_parts.append("Bitget ticker ATL"); break
            except Exception as _e: _swallow(_e)
    except Exception as _e: _swallow(_e)
    # Bitget's ticker has no all-time fields, so walk the candle history BACKWARDS from today (weekly candles first: 1000 weeks ~ 19 years per call),
    # then daily candles. Works whether or not the market reports a listing date. Weekly highs/lows contain every daily extreme.
    def _walk(tf, step_ms, pages):
        highs, lows = [], []; until = None; prev_oldest = None
        for _ in range(pages):
            params = {"until": until} if until else {}
            try: batch = exchange.fetch_ohlcv(sym, tf, limit=1000, params=params)
            except Exception as e:
                if until is None: raise
                log(f"ATH/ATL {sym} {tf} page: {str(e)[:70]}"); break
            valid = []
            for c in (batch or []):
                try:
                    ts, high, low = int(c[0]), float(c[2]), float(c[3])
                    if ts > 0 and math.isfinite(high) and math.isfinite(low) and low > 0 and high >= low:
                        valid.append(c)
                except Exception: continue
            if not valid: break
            highs.extend(float(c[2]) for c in valid); lows.extend(float(c[3]) for c in valid)
            oldest = min(int(c[0]) for c in valid)
            if prev_oldest is not None and oldest >= prev_oldest: break
            prev_oldest = oldest; until = oldest - 1
            if len(valid) < 20: break              # reached the start of the listing
        return highs, lows
    if ath is None or atl is None:
        for tf, step, pages in (("1w", 604800000, 6), ("1d", 86400000, 12)):
            try:
                highs, lows = _walk(tf, step, pages)
                if highs and lows:
                    if ath is None: ath = max(highs)
                    if atl is None: atl = min(lows)
                    source_parts.append(f"Bitget {tf} candles")
                    break
            except Exception as e: log(f"ATH/ATL history {sym} {tf}: {str(e)[:100]}")
    if (ath is None or atl is None):
        try:                                       # last resort: whatever recent daily history the exchange returns by default
            rec = [c for c in (exchange.fetch_ohlcv(sym, "1d", limit=200) or []) if c and len(c) >= 5 and float(c[2] or 0) > 0 and float(c[3] or 0) > 0]
            if rec:
                if ath is None: ath = max(float(c[2]) for c in rec)
                if atl is None: atl = min(float(c[3]) for c in rec)
                source_parts.append("Bitget recent daily candles")
        except Exception as e: log(f"ATH/ATL recent {sym}: {str(e)[:100]}")
    if ath is None or atl is None:
        try:
            live = float((exchange.fetch_ticker(sym) or {}).get("last") or 0)
        except Exception: live = 0.0
        fallback = _coingecko_ath_atl(sym, live if live > 0 else None)
        if fallback:
            cg_ath, cg_atl, cg_updated = fallback
            if ath is None: ath = cg_ath
            if atl is None: atl = cg_atl
            source_parts.append("CoinGecko")
            source_time = cg_updated
        else:
            source_time = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(now))
    else:
        source_time = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(now))
    if ath is not None and atl is not None and (not math.isfinite(float(ath)) or not math.isfinite(float(atl)) or float(ath) < float(atl)):
        log(f"ATH/ATL {sym}: inconsistent extremes rejected")
        ath = atl = None
        source_parts = []
    result = (ath, atl)
    ttl = _ATHATL_TTL if ath is not None and atl is not None else 300
    with _ATHATL_LOCK:
        _ATHATL_CACHE[sym] = (now, result, ttl)
        _ATHATL_META[sym] = {"source": " + ".join(dict.fromkeys(source_parts)) or "Bitget unavailable; CoinGecko unavailable",
                             "timestamp": source_time}
    return result

_DISPLAY_EXCHANGES = {}
_DISPLAY_EXCHANGE_LOCK = threading.Lock()
_DISPLAY_CANDLE_CACHE = {}
_DISPLAY_CANDLE_CACHE_LOCK = threading.Lock()

def _display_exchange(name):
    with _DISPLAY_EXCHANGE_LOCK:
        ex = _DISPLAY_EXCHANGES.get(name)
        if ex is None:
            cls = getattr(ccxt, name)
            ex = cls({"enableRateLimit": True, "timeout": 8000})
            ex.load_markets()
            _DISPLAY_EXCHANGES[name] = ex
        return ex

def _validated_display_candles(rows, timeframe="1h", minimum=21):
    """Reject malformed, duplicate, forming or stale candles before calculating displayed indicators."""
    seconds = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}.get(timeframe, 3600)
    now_ms = int(time.time() * 1000)
    valid = []; previous = 0
    for c in rows or []:
        try:
            if len(c) < 6: continue
            ts = int(c[0]); o, h, lo, close, vol = map(float, c[1:6])
            if ts <= previous or ts + seconds * 1000 > now_ms: continue
            if ts <= 0 or ts > now_ms: continue
            if not all(math.isfinite(v) for v in (o, h, lo, close, vol)): continue
            if min(o, h, lo, close) <= 0 or vol < 0 or h < max(o, lo, close) or lo > min(o, h, close): continue
            valid.append([ts, o, h, lo, close, vol]); previous = ts
        except Exception: continue
    if len(valid) < minimum: return []
    # Older candles are expected; only the newest completed candle must be recent.
    if now_ms - valid[-1][0] > seconds * 1000 * 3: return []
    return valid

def _market_symbol_for_base(ex, base):
    """Map a Bitget base asset to a real external USD/stablecoin spot market."""
    markets = getattr(ex, "markets", {}) or {}
    choices = []
    for market in markets.values():
        try:
            if str(market.get("base") or "").upper() != str(base).upper(): continue
            if str(market.get("quote") or "").upper() not in ("USDT", "USDC", "USD"): continue
            if market.get("active") is False or market.get("spot") is False: continue
            symbol = market.get("symbol")
            if symbol: choices.append(({"USDT": 0, "USDC": 1, "USD": 2}.get(str(market.get("quote")).upper(), 9), symbol))
        except Exception: continue
    return min(choices)[1] if choices else None

def _market_candles_with_fallback(sym, timeframe="1h", limit=40, minimum=21):
    """Fetch verified completed candles from external spot exchanges only; Bitget is never an indicator source."""
    base = str(sym).split("/")[0].upper()
    providers = ("binance", "okx", "kucoin", "bybit", "gateio", "mexc", "coinbase")
    failures = []
    for name in providers:
        label = name.capitalize()
        try:
            ex = _display_exchange(name)
            market_symbol = _market_symbol_for_base(ex, base)
            if not market_symbol:
                failures.append(label + ": pair not listed")
                continue
            with _DISPLAY_EXCHANGE_LOCK:
                raw = ex.fetch_ohlcv(market_symbol, timeframe, limit=limit)
            candles = _validated_display_candles(raw, timeframe, minimum)
            if candles:
                ts = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(candles[-1][0] / 1000))
                return candles, label + " (" + market_symbol + ")", ts
            failures.append(label + ": insufficient/stale candles")
        except Exception as e:
            failures.append(label + ": " + str(e)[:55])
            log(f"market candles {label} {sym} {timeframe}: {str(e)[:80]}")
    return [], "No verified external source (" + "; ".join(failures[:4]) + ")", None

def holdings_technical_metrics(sym, timeframe="1h"):
    """Display-only technicals sourced only from CoinGecko market-price history."""
    now = time.time()
    cache_key = ("coingecko", sym, timeframe)
    with _DISPLAY_CANDLE_CACHE_LOCK:
        cached = _DISPLAY_CANDLE_CACHE.get(cache_key)
        if cached and now - cached[0] < 1800: return cached[1]
    result = _coingecko_technical_metrics(sym, timeframe)
    with _DISPLAY_CANDLE_CACHE_LOCK: _DISPLAY_CANDLE_CACHE[cache_key] = (now, result)
    return result

def reserve_breakdown(free_usdt):
    """Current uncommitted reserve, split into bot-accessible and owner-only amounts."""
    try:
        free = max(0.0, float(free_usdt))
        pending = min(free, pending_rebuy_usdt())
        uncommitted = max(0.0, free - pending)
        protected = _protected_reserve_amount(uncommitted)
        released = min(protected, max(0.0, float(kv_get("protected_reserve_released_usdt", "0") or 0)))
        protected_locked = max(0.0, protected - released)
        bot_accessible = max(0.0, uncommitted - protected)
        return {"total": uncommitted, "protected": protected_locked,
                "released": released, "bot_accessible": bot_accessible,
                "pending": pending}
    except Exception as e:
        log(f"reserve breakdown failed closed: {str(e)[:80]}")
        return {"total": 0.0, "protected": 0.0, "released": 0.0,
                "bot_accessible": 0.0, "pending": 0.0}


def release_protected_reserve():
    """Release the currently protected reserve to owner-directed manual buys only."""
    bal = exchange.fetch_balance() or {}
    free = float((bal.get("free") or {}).get("USDT", 0) or 0)
    snap = reserve_breakdown(free)
    newly_released = snap["protected"]
    if newly_released < 0.01:
        return "No protected reserve is currently available to release."
    old = max(0.0, float(kv_get("protected_reserve_released_usdt", "0") or 0))
    kv_set("protected_reserve_released_usdt", round(old + newly_released, 8))
    return (f"✅ ${newly_released:.2f} released to MANUAL-ONLY funds. "
            "Automatic buys and DCA cannot use this released amount. "
            "Refresh Holdings to see the updated breakdown.")


def lock_protected_reserve():
    """Re-lock all owner-released reserve; never moves funds on the exchange."""
    snap_before = None
    try:
        bal = exchange.fetch_balance() or {}
        free = float((bal.get("free") or {}).get("USDT", 0) or 0)
        snap_before = reserve_breakdown(free)
    except Exception as e:
        return f"❌ Could not verify reserve balance; nothing changed: {str(e)[:100]}"
    released = float((snap_before or {}).get("released", 0.0))
    if released < 0.01:
        return "No manually released reserve is currently available to re-lock."
    kv_set("protected_reserve_released_usdt", "0")
    return f"🔒 ${released:.2f} re-locked as protected reserve. It is no longer available for manual buys."


def holdings_text():
    """Live spot holdings summary followed by one three-line record per eligible coin."""
    try:
        bal = REAL.fetch_balance() or {}
        totals, free = bal.get("total") or {}, bal.get("free") or {}
        coins = held_coins(bal, min_value=0.0)
        free_usdt = max(0.0, float(free.get("USDT", 0) or 0))
        coin_value = sum(float(amount) * float(price) for _, _, amount, price in coins)
        # Requested live balance is deployable free USDT plus all non-USDT spot coin value.
        total_live = free_usdt + coin_value
        open_pnl = 0.0
        tracked = {p["symbol"]: p for p in get_positions()}
        for sym, _, amount, price in coins:
            p = tracked.get(sym)
            if p:
                open_pnl += (float(price) - float(p.get("entry_price") or price)) * min(float(amount), float(p.get("quantity") or 0))
        rate = ngn_rate()
        sentiment = str((STATE.get("market_regime") or {}).get("name") or "Neutral").replace("_", " ").title()
    except Exception as e:
        return f"❌ Could not read the live Bitget account: {str(e)[:120]}"
    try:
        verdicts = list(CtxPool(max_workers=min(8, len(coins))).map(lambda c: position_advice(c[0]), coins)) if coins else []
    except Exception as e:
        log(f"holdings verdicts: {str(e)[:100]}")
        verdicts = [("MONITOR", None)] * len(coins)
    stamp = time.strftime("%d/%m/%Y %H:%M", time.localtime())
    lines = [
        f"HOLDINGS | {sentiment} | {stamp}",
        "────────────────────────────",
        f"Total Live Balance: {total_live:,.2f} USDT",
        "",
        f"Coin: {coin_value:,.2f} USDT       Free: {free_usdt:,.2f} USDT",
        f"PnL: {open_pnl:+,.2f} USDT",
        f"Exchange rate: ₦{float(rate):,.2f} / USDT" if rate else "Exchange rate: unavailable",
        "────────────────────────────"
    ]
    for (sym, coin, amount, price), (verdict, _advice_rsi) in zip(coins, verdicts):
        lines.extend([
            f"{coin:<12} {amount:.8g}",
            f"             {amount * price:,.2f} USDT",
            f"             {verdict}",
            ""
        ])
    if not coins: lines.append("No eligible coin holdings above 1 USDT.")
    return "\n".join(lines).rstrip()
_ENTRY_TIMING_CACHE = {}

def entry_timing(sym, ticker=None, force=False):
    """Build an entry-timing label from 1h structure, RSI, extension and short-term impulse."""
    cached = _ENTRY_TIMING_CACHE.get(sym)
    if cached and not force and time.time() - cached[0] < 90:
        return cached[1]
    try:
        t = ticker or exchange.fetch_ticker(sym)
        candles = _closed_ohlcv(exchange.fetch_ohlcv(sym, '1h', limit=35), '1h')
        closes = [float(c[4]) for c in candles if c and c[4] is not None]
        vols = [float(c[5] or 0) for c in candles if c and c[4] is not None and len(c) > 5]
        if len(closes) < 21:
            raise ValueError("insufficient 1h candles")
        volx = None                                      # recent hourly volume (last 3 candles) against the 20 before them
        if len(vols) >= 23 and sum(vols[-23:-3]) > 0: volx = (sum(vols[-3:]) / 3) / (sum(vols[-23:-3]) / 20)
        price = float(t.get('last') or closes[-1])
        ma5 = sum(closes[-5:]) / 5
        ma10 = sum(closes[-10:]) / 10
        ma20 = sum(closes[-20:]) / 20
        rsi = rsi_wilder(closes)
        extension = (price / ma20 - 1) * 100 if ma20 else 0.0
        impulse = (closes[-1] / closes[-4] - 1) * 100 if closes[-4] else 0.0
        change24 = float(t.get('percentage') or 0)
        # Late takes priority: avoid buying an already stretched/overheated move.
        if ((rsi is not None and rsi >= 68) or extension >= 4.0 or impulse >= 4.0 or change24 >= 20.0):
            label = "LATE"
            reason = "overextended / overheated"
        elif (price > ma5 > ma10 > ma20 and rsi is not None and 48 <= rsi <= 62
              and 0 <= extension <= 2.5 and impulse <= 3.0 and change24 < 15.0):
            label = "EARLY"
            reason = "uptrend building; not stretched"
        else:
            label = "NEUTRAL"
            reason = "trend or confirmation incomplete"
        result = {"label": label, "reason": reason, "rsi": rsi, "extension": extension, "volx": volx, "sym": sym,
                  "impulse": impulse, "change24": change24, "price": price, "ma5": ma5, "ma10": ma10, "ma20": ma20}
        _ENTRY_TIMING_CACHE[sym] = (time.time(), result)
        return result
    except Exception as e:
        result = {"label": "NEUTRAL", "reason": "insufficient market data", "rsi": None,
                  "extension": None, "impulse": None, "change24": None, "price": None}
        _ENTRY_TIMING_CACHE[sym] = (time.time(), result)
        log(f"entry timing {sym}: {str(e)[:80]}")
        return result

def _ago(t):
    if not t: return "never"
    d = int(time.time() - t)
    return f"{d}s ago" if d < 90 else f"{d//60}m ago" if d < 5400 else f"{d//3600}h ago"

def scan_monitor_text():
    sc = STATE.get("scan") or {}; au = STATE.get("audit") or {}; ss = STATE.get("scanstat") or {}; hb = time.time() - STATE["hb_engine"]
    def res(key, ok_start):
        x = sc.get(key)
        if not x: return "never", "—"
        st = x["status"]
        if key == "pb" and st.startswith("scanned") and ss.get("pb"):
            st = f"{ss['pb']['n']}/{ss['pb']['universe']} · {sum(1 for g in STATE['gates'] if g[1])} pass"
        elif key == "mo" and st.startswith("screened"):
            m = STATE.get("monitor") or {}; st = f"{m.get('scored', 0)} · {sum(1 for r in (STATE.get('momentum') or []) if _is_buy_advice(r))} advice"
        return _ago(x["t"]), st[:20]
    rows = [("Engine", f"{int(hb)}s ago", "🟢 alive" if hb < 120 else "🔴 SILENT"),
            ("Telegram", f"{int(time.time() - STATE['hb_tg'])}s ago", "🟢 ok" if time.time() - STATE["hb_tg"] < 120 else "🔴 SILENT"),
            ("Pullback", *res("pb", "scanned")), ("Momentum", *res("mo", "screened")), ("Mo. buy", *res("mo_buy", "")),
            ("Audit", _ago(au.get("t")), f"{len(au.get('fixed', []))} fixed · {len(au.get('open', []))} open" if au else "not run"),
            ("UptimeRbt", _ago(STATE.get("last_ping")), "🔴 silent" if ping_problem() else ("🟢 ok" if STATE.get("last_ping") else "no ping yet")),
            ("Breaker", "—", "🛑 TRIPPED" if STATE["breaker"] else f"ok · err {len(STATE['errors'])}/{BREAKER_ERRORS}"),
            ("Workers", "—", f"{SCAN_WORKERS} · {SCAN_RPS:g} req/s")]
    t = f"{'Item':<9} {'Last':>7}  Result\n" + "\n".join(f"{a:<9} {b:>7}  {c}" for a, b, c in rows)
    return "📡 <b>SCAN MONITOR</b>\n<pre>" + html.escape(t) + "</pre>"

def monitor_text():
    m = STATE.get("monitor")
    if not m: return "🛰 <b>COIN MONITOR</b>\n<pre>No momentum scan finished yet. Tap Refresh.</pre>"
    ago = int((time.time() - m["t"]) / 60)
    if not m.get("rows"):
        return f"🛰 <b>COIN MONITOR</b> · {ago} min ago\n<pre>Scan done: no coin passed the pre-filter (24H +3..{MOMENTUM_MAX_24H:.0f}%, vol ≥ ${MOMENTUM_MIN_VOLUME/1e6:.0f}M).</pre>"
    n = lambda v: f"{v:.0f}" if v is not None else "—"
    head = f"{'#':<2} {'Coin':<6} {'Price':>8} {'RSI':>5} {'M':>3}  Result"
    body = "\n".join(f"{i:<2} {r['sym'].split('/')[0][:6]:<6} {_px(r['price']) if r['price'] else '—':>8} {n(r['rsi']) + '/' + n(r['rsi_4h']):>5} {r['score']:>3}  "
                      + ("✅ BUY" if _is_buy_advice(r) else (r.get("why") or "wait")[:13]) for i, r in enumerate(m["rows"][:6], 1))
    return f"🛰 <b>COIN MONITOR</b> · {ago}m ago · {m['scored']}/{m['n']} scored\n<pre>{html.escape(head + chr(10) + body)}</pre>"

def _short_fail(f):
    f = f or ""
    for k, v in (("RSI", None), ("24H", "24H range"), ("volume", "volume"), ("spread", "spread"), ("cooling", "cooldown"), ("stretched", "stretched"),
                 ("spike", "15m spike"), ("trend", "trend"), ("candle", "no data"), ("15m data", "no data"), ("gate error", "error")):
        if k in f:
            if k == "RSI":
                m = re.search(r"RSI (\d+) outside (\d+)-(\d+)", f)
                return f"RSI {m.group(1)} {'low' if int(m.group(1)) < int(m.group(2)) else 'high'}" if m else "RSI"
            return v
    return f[:12]

def gates_text():
    rows = STATE.get("gate_rows") or []
    if not rows: return "🚦 GATES\nNo scan yet."
    ss = (STATE.get("scanstat") or {}).get("pb"); npass = sum(1 for r in rows if r[3])
    ranked = sorted(rows, key=lambda r: (not r[3], len(r[4] or []), 0))[:12]          # passes first, then the closest misses
    head = f"{'#':<2} {'Coin':<6} {'24H%':>7} {'RSI':>4}  Result"
    tiers = STATE.get("volume_tiers") or {}
    body = "\n".join(f"{i:<2} {r[0].split('/')[0][:6]:<6} {(('%+.1f%%' % r[1]) if r[1] is not None else '—'):>7} {(round(r[2]) if r[2] is not None else '—'):>4}  "
                      + ("✅ PASS" if r[3] else _short_fail((r[4] or [''])[0]))
                      + (" 💪" if tiers.get(r[0]) == "STRONG" else " · base vol") for i, r in enumerate(ranked, 1))
    line = f"🚦 GATES · {len(rows)}" + (f"/{ss['universe']}" if ss else "") + f" coins · ✅ {npass} pass" + (f" · {ss['secs']:.1f}s" if ss else "")
    bt = STATE.get("btc")
    rg = STATE.get("market_regime") or {}
    regime_line = f"\n🌐 Market regime: {rg.get('name', 'pending')} — {rg.get('reason', 'waiting for scan')}" if REGIME_ROUTER_ENABLED else "\n🌐 Market regime router: OFF"
    return f"{line}\nVolume: watch ≥${VOLUME_MONITOR_USDT:,.0f} · standard entry ≥${MIN_VOLUME_USDT:,.0f} · strong confirmation ≥${VOLUME_STRONG_CONFIRM_USDT:,.0f}\n{head}\n{body}" + (f"\n₿ RSI {bt[0]:.0f} {'BLOCKING' if STATE['btc_blocked'] else 'ok'}" if bt else "") + regime_line

def show_portfolio(mid=None):
    try:
        bal = exchange.fetch_balance() or {}
        snap = reserve_breakdown(float((bal.get("free") or {}).get("USDT", 0) or 0))
    except Exception:
        snap = {"protected": 0.0, "released": 0.0}
    rows = []
    if snap.get("protected", 0.0) >= 0.01:
        rows.append([("🔓 Release protected reserve to manual buys", "rs:release")])
    if snap.get("released", 0.0) >= 0.01:
        rows.append([("🔒 Re-lock released reserve", "rs:lock")])
    rows.append([("🔄 Refresh", "pf:r"), ("⚙️ System", "sys:panel")])
    show(holdings_text(), inline(rows), None, mid)

def momentum_text():
    rows = STATE.get("momentum") or []
    btc_state = "⚠️ BTC DOWN (reduced size)" if STATE.get("btc_blocked") else "✅ BTC ok"
    rs_note = f" · must beat BTC by ≥{MOMENTUM_RS_MIN_PCT}% over {MOMENTUM_RS_LOOKBACK_H}h" if MOMENTUM_USE_RELATIVE_STRENGTH else ""
    if not rows:
        return (f"🚀 MOMENTUM\n{btc_state}{rs_note}\n"
                f"No coins pass AI + RSI 1h≤{int(MOMENTUM_MAX_RSI_1H)} & 4h≤{int(MOMENTUM_MAX_RSI_4H)}.\n"
                f"Rescans every 15 min.")
    lines = [f"🚀 MOMENTUM — approved {len(rows)} (last scan {time.strftime('%H:%M', time.gmtime())} UTC)", btc_state + rs_note, ""]
    for i, r in enumerate(rows, 1):
        rs_str = f"  RS +{r['rs']:.1f}%" if r.get("rs") is not None else ""
        lines.append(f"{i}. {r['sym'].split('/')[0]:<8} M {r['score']:>3}  R {r['risk']:>3}  RSI {r['rsi']:>3.0f}/{r['rsi_4h']:>3.0f}  {r['pct']:+6.1f}%{rs_str}")
    return "\n".join(lines)

def momentum_kb():
    rows = STATE.get("momentum") or []
    buttons = [[(f"🔍 {r['sym'].split('/')[0]}", f"analyze:{r['sym'].split('/')[0]}")] for r in rows[:5]]
    buttons.append([("💼 Holdings", "pf:r"), ("⚙️ System", "sys:panel")])
    return inline(buttons)

def analyze_coin_momentum(r):
    sym = r["sym"]
    verdict_line = "✅ BUY-ADVICE" if _is_buy_advice(r) else ("⚠️ AI REJECTED" if r.get("ai_approved") is False else "⏸ WAIT")
    ai_line = ("🧠 AI ✅ " if r.get("ai_approved") else "🧠 AI ⛔ ") + (r.get("ai_reason","")[:120] or "no reason")
    btc_line = "⚠️ BTC DOWN — buy would use reduced size" if STATE.get("btc_blocked") else "✅ BTC ok"
    rs_line = f"RS +{r['rs']:.1f}% vs BTC (need ≥{MOMENTUM_RS_MIN_PCT}%)" if r.get("rs") is not None else "RS off"
    return (f"🚀 {sym} — MOMENTUM\n"
            f"━━━━━━━━━━━━━━━━━\n"
            f"Verdict: {verdict_line}\n"
            f"Momentum {r['score']}/100 | Fake-risk {r['risk']}/100\n"
            f"Price ${r['price']:.6g} | 24h {r['pct']:+.1f}%\n"
            f"RSI 1h {r['rsi']:.0f} | 4h {r['rsi_4h']:.0f}\n"
            f"{rs_line}\n"
            f"Flags: {', '.join(r['flags']) if r['flags'] else 'none'}\n"
            f"{ai_line}\n{btc_line}")

def stats_text():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM trades")]; c.close()
    if not rows: return "📊 No closed trades yet."
    wins = [r for r in rows if r['pnl'] > 0]; tot = sum(r['pnl'] for r in rows)
    return f"📊 STATS\nTrades {len(rows)} | Win rate {len(wins)/len(rows)*100:.0f}%\nTotal PnL {tot:+.2f} USDT"

def system_text():
    d = daily_row()
    try: momo_today = int(kv_get(f"momo_count:{today()}", 0) or 0)
    except Exception: momo_today = 0
    chat_len = len(STATE.get("chat") or [])
    pb_state = f"ON ({'BTC ok' if not STATE.get('btc_blocked') else 'BTC BLOCKING'})" if STRATEGY_PULLBACK else "OFF"
    mo_state = (f"ON (RS ≥ {MOMENTUM_RS_MIN_PCT}%)" if MOMENTUM_USE_RELATIVE_STRENGTH else "ON (no RS filter)") if STRATEGY_MOMENTUM else "OFF"
    return (_ptag() + f"⚙️ SYSTEM\nTrading: {'PAUSED' if BOT_PAUSED else 'active'}\n"
            f"Pullback: {pb_state}\n"
            f"Momentum: {mo_state}\n"
            f"BTC filter: {'BLOCKING' if STATE['btc_blocked'] else 'ok'}\n"
            f"Open {len(get_positions())}/{MAX_OPEN_POSITIONS} | Today PnL {d['pnl']:+.2f} USDT\n"
            f"Momentum buys: {momo_today}/{MOMENTUM_MAX_PER_DAY}\n"
            f"Chat: {'ON' if STATE.get('chat_mode') else 'off'} · {chat_len} messages")

def system_panel(mid=None):
    # Resume remains available as /resume, but is intentionally not exposed as a button.
    rows = []
    if not BOT_PAUSED:
        rows.append([("⏸ Pause trading", "sys:pause")])
    rows += [
        [("📊 Stats", "sys:stats"), ("🩺 Audit", "sys:audit")],
        [("❤️ Health", "sys:health"), ("🚨 Emergency", "a:emerg")],
        [("🤖 AI Doctor", "sys:doctor"), ("🛑 Break", "sys:break")],
        [("💬 Ask AI", "sys:chat"), ("💼 Holdings", "pf:r")],
        [("🏠 Main menu", "m:main")],
    ]
    show(system_text(), inline(rows), None, mid)

def audit_system():
    issues = []
    # Configuration checks are intentionally read-only; deployment-specific values
    # cannot be inferred from the source defaults alone.
    if not DB_PERSISTENT:
        issues.append("SQLite path is not confirmed on persistent storage; positions and safety locks may be lost on restart")
    if not (0 < float(RISK_PER_TRADE_PCT) <= 2.0):
        issues.append(f"risk-per-trade setting is outside the supported range ({RISK_PER_TRADE_PCT:g}%)")
    if not (0 < float(MAX_TRADE_PCT_OF_EQUITY) <= 20.0):
        issues.append(f"individual position cap exceeds 20% ({MAX_TRADE_PCT_OF_EQUITY:g}%)")
    if not (20.0 <= float(MAX_PORTFOLIO_EXPOSURE_PCT) <= 90.0):
        issues.append(f"portfolio exposure cap is outside the supported range ({MAX_PORTFOLIO_EXPOSURE_PCT:g}%)")
    try: exchange.fetch_ticker('BTC/USDT')
    except Exception as e: issues.append(f"Bitget API: {str(e)[:80]}")
    try:
        totals = exchange.fetch_balance().get('total', {})
        for p in get_positions():
            sym = p['symbol']; coin = sym.split('/')[0]
            try: price = exchange.fetch_ticker(sym)['last']
            except Exception: issues.append(f"no price for {sym}"); continue
            held = float(totals.get(coin, 0) or 0)
            if held * price < 1.0: issues.append(f"{coin}: tracked but not in account")
            if p['quantity'] * p['stop_loss'] >= 1.05 and stop_open(sym, p['quantity'], p['stop_loss']) is False:
                issues.append(f"{coin}: no verified exchange stop")
    except Exception as e: issues.append(f"account: {str(e)[:80]}")
    now = time.time(); pp = ping_problem()
    if pp: issues.append(pp)
    if now - STATE["hb_engine"] > 180: issues.append(f"engine silent {int(now-STATE['hb_engine'])}s")
    if now - STATE["hb_tg"] > 180: issues.append(f"telegram silent {int(now-STATE['hb_tg'])}s")
    return issues

# ---------------- SELF-HEAL ----------------
AUDIT_SECONDS = _eint("AUDIT_SECONDS", "900")   # self-audit and repair every 15 min (0 = off)
QTY_DRIFT_PCT = 3.0                                       # database vs account quantity tolerance

def stop_orders(sym):
    """Open stop (trigger sell) orders for a symbol, or None when the exchange cannot be read."""
    try: return [o for o in exchange.fetch_open_orders(sym, params={'trigger': True}) if o.get('side') == 'sell']
    except Exception as e: note_error("stop list", e); return None

def merge_duplicate_positions(fixed):
    with EXEC_LOCK:
        return _merge_duplicate_positions_locked(fixed)

def _merge_duplicate_positions_locked(fixed):
    """The same coin tracked twice (symbol variants): merge into one row with the summed quantity and the weighted entry."""
    groups = {}
    for p in get_positions(): groups.setdefault(p['symbol'].split('/')[0].split(':')[0].upper(), []).append(p)
    for coin, ps in groups.items():
        if len(ps) < 2: continue
        canon = [x for x in ps if x['symbol'] == f"{coin}/USDT"]          # keep the normal spot symbol the bot uses everywhere
        keep = canon[0] if canon else max(ps, key=lambda x: x['quantity'] * x['entry_price'])
        q = sum(x['quantity'] for x in ps); entry = sum(x['quantity'] * x['entry_price'] for x in ps) / q if q > 0 else keep['entry_price']
        update_position(keep['symbol'], quantity=q, entry_price=entry, peak_price=max((x['peak_price'] or 0) for x in ps),
                        opened_at=min((x['opened_at'] or int(time.time())) for x in ps),
                        entry_fee_usdt=sum(float(x.get('entry_fee_usdt') or 0) for x in ps))
        for x in ps:
            if x['symbol'] != keep['symbol']: cancel_orders(x['symbol']); remove_position(x['symbol'], "merged duplicate")
        fixed.append(f"{coin}: {len(ps)} duplicate rows merged into one ({q:.6g})")

def reconcile_balances(fixed, problems):
    with EXEC_LOCK:
        return _reconcile_balances_locked(fixed, problems)

def _reconcile_balances_locked(fixed, problems):
    """Make the database match the account: drop positions that are gone, fix drifted quantities, adopt untracked coins."""
    try: bal = exchange.fetch_balance(); totals = bal.get('total', {})
    except Exception as e: problems.append(f"account unreadable: {str(e)[:60]}"); return
    for p in get_positions():
        sym = p['symbol']; coin = sym.split('/')[0]
        try: price = exchange.fetch_ticker(sym)['last']
        except Exception: problems.append(f"no price for {sym}"); continue
        held = float(totals.get(coin, 0) or 0)
        consistent, _, mismatch = position_balance_consistent(p, totals)
        if not consistent:
            # Spot balances are fungible: total wallet quantity cannot identify which
            # units belong to the bot versus a manual/adopted holding. Never rewrite
            # or delete the tracked position from this aggregate balance.
            problems.append(f"{coin}: ownership/balance mismatch ({mismatch}); tracking and exchange orders left unchanged pending verified reconciliation")
        elif held * price < 1.0:
            problems.append(f"{coin}: tracked balance is below $1; position retained pending stop/fill verification")
    tracked = {p['symbol'].split('/')[0].split(':')[0].upper() for p in get_positions()}
    try: loose = [(c, a * px) for sym, c, a, px in held_coins(bal) if c.upper() not in tracked]
    except Exception as e: problems.append(f"untracked check failed: {str(e)[:60]}"); return
    if loose:
        names = ", ".join(f"{c} (~${v:.2f})" for c, v in loose)
        if ADOPT_UNTRACKED and not SELL_LEFTOVERS: adopt_untracked(); fixed.append(f"untracked coins now tracked with a stop: {names}")
        else: problems.append(f"untracked coins not managed: {names}")

def repair_stops(fixed, problems):
    with EXEC_LOCK:
        return _repair_stops_locked(fixed, problems)

def _repair_stops_locked(fixed, problems):
    """Exactly one exchange stop per position, right size and price. Spot stops lock the coins, so a wrong/duplicate stop is cancelled first, then a new one is placed and VERIFIED."""
    for p in get_positions():
        sym = p['symbol']; coin = sym.split('/')[0]; q = p['quantity']
        # Raise legacy stops only where this improves protection; never lower a tighter stop.
        try:
            entry = float(p.get("entry_price") or 0); old_sl = float(p.get("stop_loss") or 0)
            baseline_sl = entry * (1.0 - STOP_LOSS_PCT / 100.0)
            if entry > 0 and old_sl > 0 and baseline_sl > old_sl:
                live_px = float((exchange.fetch_ticker(sym) or {}).get("last") or 0)
                if live_px > baseline_sl:
                    update_position(sym, stop_loss=baseline_sl)
                    p["stop_loss"] = baseline_sl
                    fixed.append(f"{coin}: legacy stop raised to current {STOP_LOSS_PCT:g}% baseline (protection improved)")
        except Exception as e:
            log(f"stop baseline migration {sym}: {str(e)[:80]}")
        if q * p['stop_loss'] < 1.05: continue
        orders = stop_orders(sym)
        if orders is None: problems.append(f"{coin}: stops unreadable"); continue
        def right(o):
            amt, px = _stop_amount(o), _stop_price(o)
            if amt is None or px is None: return False
            try:
                expected_q = float(exchange.amount_to_precision(sym, q))
                expected_px = float(exchange.price_to_precision(sym, p['stop_loss']))
                return abs(amt - expected_q) <= max(1e-12, expected_q * 1e-8) and abs(px - expected_px) <= max(1e-12, expected_px * 1e-8)
            except Exception: return False
        good = [o for o in orders if right(o)]
        if len(orders) == 1 and len(good) == 1: continue
        keep = good[0] if good else None; cancelled = 0
        for o in orders:
            if o is keep: continue
            try: exchange.cancel_order(o['id'], sym, {'trigger': True}); cancelled += 1
            except Exception as e: log(f"cancel stop err {sym}: {e}")
        if keep is not None:
            if cancelled: fixed.append(f"{coin}: {cancelled} duplicate stop(s) cancelled")
            continue
        ok = False
        for _ in range(3):
            time.sleep(1)
            if replace_stop_safely(sym, q, p['stop_loss']):
                ok = True; break      # replacement is visible before any old stop is cancelled
        if ok: fixed.append(f"{coin}: " + ("wrong stop replaced" if orders else "missing stop placed") + f" @ {p['stop_loss']:.6g} (verified)")
        else: problems.append(f"{coin}: could not place a verified exchange stop; existing stop orders were preserved where possible")

def audit_and_heal(manual=False):
    """Repair what can be repaired, then report what is left. Runs on a timer inside run_bot and on /audit."""
    fixed, problems = [], []
    if not LOCK.acquire(timeout=20):
        if manual: send_alert("🩺 AUDIT: the trading loop is busy scanning (holds the lock). Try again in a minute - the automatic audit still runs.")
        return
    try:
        for step in (merge_duplicate_positions, reconcile_balances, repair_stops):
            try:
                if step is merge_duplicate_positions: step(fixed)
                else: step(fixed, problems)
            except Exception as e: problems.append(f"{step.__name__} failed: {str(e)[:60]}"); note_error("heal", e)
    finally: LOCK.release()
    remaining = audit_system()
    for r in problems:
        if r not in remaining: remaining.append(r)
    prev = STATE.get("audit") or {}
    STATE["audit"] = {"t": time.time(), "fixed": fixed, "open": remaining, "fixed_total": prev.get("fixed_total", 0) + len(fixed)}
    if not (fixed or remaining) and not manual: return
    msg = "🩺 AUDIT"
    if fixed: msg += "\n🔧 Repaired:\n- " + "\n- ".join(fixed)
    if remaining: msg += "\n⚠️ Still wrong:\n- " + "\n- ".join(remaining)
    if not (fixed or remaining): msg += "\n✅ All checks passed."
    # repairs are always reported (a repeating repair is a symptom); only an unchanged list of open problems stays quiet for 6 h
    if not manual and not fixed and msg == STATE.get("audit_last") and time.time() - STATE.get("audit_last_t", 0) < 21600: return
    STATE["audit_last"], STATE["audit_last_t"] = msg, time.time()
    send_alert(msg)

def run_audit(): audit_and_heal(manual=True)

# ---------------- SYSTEM KNOWLEDGE (what the AIs know about their own home) ----------------
ARCH_KNOWLEDGE = (
 "ARCHITECTURE (you are part of this system):\n"
 "- GitHub: the code repo (app.py = trading bot + Flask web server; requirements.txt; optional dashboard.py = Streamlit view of sniper.db). Render auto-deploys from GitHub on every push/commit and restarts the bot.\n"
 "- Render: runs `python app.py` as a web service. Flask serves '/' so Render sees an open PORT and UptimeRobot can ping it. All secrets (Bitget keys, Telegram token, Groq/Gemini keys) are Render environment variables, never in GitHub.\n"
 "- UptimeRobot: pings the Render URL every ~5 min. Without pings the free Render web service sleeps after ~15 min idle, and a sleeping bot stops scanning, trading, polling Telegram and managing positions.\n"
 "- Inside app.py: Flask thread; supervisor thread (restarts dead engine/Telegram threads, exits the process if the engine hangs >10 min so Render restarts it); engine heartbeat manages positions/stops every 20s; a separate rate-limited background scan cycle runs pullback + momentum discovery without blocking position management; self-audit/heal and AI doctor run periodically; Telegram thread long-polls getUpdates.\n"
 "- Data: SQLite at DB_PATH (positions, fee-aware trades, daily equity/PnL and kv safety state). Configure a Render persistent disk and RENDER_DISK_PATH=/var/data (or DB_PATH=/var/data/sniper.db); ephemeral storage loses position and safety history on restart. Pause and circuit-breaker states are restored from SQLite.\n"
 "- Exchange: Bitget spot via ccxt, three clients (engine, Telegram UI, scan workers behind a shared rate limiter). Protective stops are exchange-side trigger orders; trailing stops ratchet the exchange trigger upward after verification.\n"
 "- AIs: the three trading AIs are advisory for user-requested manual buys; they do not choose automatic strategies. Bot rules own automatic scans and entries. Automatic DCA is one add per holding cycle at the configured pullback trigger, provided the stop is below the trigger and falling-knife/risk checks pass. AI services also support system health checks and safe model self-repair.\n"
 "- Typical faults: Telegram 409 = a second process polls the same token (old GitHub Actions bot, overlapping deploy); no UptimeRobot pings = Render sleeping; DB reset = no persistent disk; 429 = rate limit (self-throttles); 404 model gone = AI self-repair switches model; 401/403 from an AI = bad key (owner must replace it in Render); breaker tripped = 5 errors in 10 min; messages older than 48h cannot be deleted by the bot.")

def runtime_facts():
    e = os.environ; up = int((time.time() - STARTED) / 60)
    on_render = bool(e.get("RENDER") or e.get("RENDER_SERVICE_NAME"))
    parts = [f"host {'Render' if on_render else 'unknown (not Render env)'}" + (f" service {e.get('RENDER_SERVICE_NAME')}" if e.get("RENDER_SERVICE_NAME") else ""),
             f"branch {e.get('RENDER_GIT_BRANCH', '?')} commit {str(e.get('RENDER_GIT_COMMIT', '?'))[:7]}", f"uptime {up//60}h{up%60:02d}m (since last deploy/restart)",
             f"DB {DB_PATH} ({'persistent disk' if DB_PERSISTENT else 'EPHEMERAL: resets each deploy/restart'})"]
    lp = STATE.get("last_ping")
    parts.append(f"UptimeRobot/web pings: {STATE.get('pings', 0)} since start, last " + (f"{int(time.time() - lp)}s ago ({STATE.get('ping_src', '?')})" if lp else "NEVER"))
    parts.append("keys present: " + ", ".join(f"{n}={'yes' if v else 'NO'}" for n, v in (("Bitget", API_KEY and API_SECRET and API_PASSPHRASE), ("Telegram", TG_TOKEN and TG_CHAT_ID), ("Groq buy approval", GROQ_KEY), ("Gemini", GEMINI_KEY))))
    parts.append(f"switches SELL_LEFTOVERS={int(SELL_LEFTOVERS)} ADOPT_UNTRACKED={int(ADOPT_UNTRACKED)} STARTUP_CLEAN={int(STARTUP_CLEAN)} workers={SCAN_WORKERS}@{SCAN_RPS:g}rps caps=pullback:{PULLBACK_MAX_CANDIDATES}/momentum:{MOMENTUM_MAX_CANDIDATES}")
    return "; ".join(parts)

def ping_problem():
    """UptimeRobot silence on Render = the service is about to sleep."""
    if not (os.environ.get("RENDER") or os.environ.get("RENDER_SERVICE_NAME")) or time.time() - STARTED < 900: return None
    lp = STATE.get("last_ping")
    if not lp: return "no web ping ever received - UptimeRobot is not reaching the Render URL (service will sleep)"
    if time.time() - lp > 600: return f"no UptimeRobot ping for {int((time.time()-lp)/60)} min (Render may sleep)"
    return None

# ---------------- AI SELF-REPAIR ----------------
# A provider retires a model -> the AI goes dark. The bot lists the provider's LIVE models, tests candidates and switches to a working one.
AI_SLOTS = {   # slot: (AI name, provider, preferred model-name fragments, best first)
    "buy":  (BUY_AI_NAME, "groq", ("gpt-oss-120b", "gpt-oss-20b", "gpt-oss")),
    "qwen": ("🧠 Groq · Qwen", "groq", ("qwen",)),
    "gpt":  ("⚡ Groq · GPT-OSS", "groq", ("gpt-oss-20b", "gpt-oss-120b", "gpt-oss")),
    "gem":  ("✨ Gemini", "gemini", ("flash",)),
}
REPAIR_COOLDOWN = _eint("REPAIR_COOLDOWN", "300")

def model_for(slot, default=""):
    m = STATE.setdefault("models", {})
    if slot not in m:
        try: m[slot] = kv_get(f"model:{slot}", "") or ""
        except Exception: m[slot] = ""
    return m[slot] or default

def set_model(slot, model):
    STATE.setdefault("models", {})[slot] = model
    try: kv_set(f"model:{slot}", model)
    except Exception as _e: _swallow(_e)

def _current_models(slot):
    cur = model_for(slot, "")
    base = {"buy": BUY_AI_MODELS, "qwen": [os.getenv("QWEN_MODEL", "qwen/qwen3.8-27b")], "gpt": ["openai/gpt-oss-20b"], "gem": GEMINI_MODELS}[slot]
    return ([cur] if cur else []) + [m for m in base if m != cur]

def list_models(provider):
    if provider == "groq":
        r = requests.get("https://api.groq.com/openai/v1/models", headers={"Authorization": f"Bearer {GROQ_KEY}"}, timeout=15)
        if not r.ok: raise RuntimeError(_api_error(r))
        bad = ("whisper", "guard", "tts", "orpheus", "embed", "safeguard", "playai", "distil", "moderation", "compound")
        return [m["id"] for m in r.json().get("data", []) if m.get("active", True) and not any(b in m["id"].lower() for b in bad)]
    r = requests.get("https://generativelanguage.googleapis.com/v1beta/models?pageSize=200", headers={"x-goog-api-key": GEMINI_KEY}, timeout=15)
    if not r.ok: raise RuntimeError(_api_error(r))
    bad = ("image", "tts", "embed", "live", "audio", "vision", "robotics", "computer", "learnlm", "gemma", "aqa", "imagen", "veo", "native")
    return [m["name"].replace("models/", "") for m in r.json().get("models", [])
            if "generateContent" in (m.get("supportedGenerationMethods") or []) and not any(b in m["name"].lower() for b in bad)]

def _ver(name): return [float(x) for x in re.findall(r"\d+(?:\.\d+)?", name)][:3] or [0.0]

def rank_models(slot, ids):
    prefs = AI_SLOTS[slot][2]
    def score(i):
        l = i.lower(); base = 0
        for k, p in enumerate(prefs):
            if p in l: base = 100 - k * 10; break
        if any(w in l for w in ("preview", "exp", "beta")): base -= 5 if base else 0
        if "lite" in l and base: base -= 3
        return (base, _ver(l))
    hit = sorted([i for i in ids if score(i)[0] > 0], key=score, reverse=True)
    return hit or sorted(ids, key=lambda i: _ver(i), reverse=True)       # nothing matches the preference: any live chat model, newest first

def _probe_model(provider, model):
    try:
        if provider == "groq":
            r = requests.post("https://api.groq.com/openai/v1/chat/completions", headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
                              json={"model": model, "messages": [{"role": "user", "content": "Reply with the single word OK"}], "max_tokens": 200, "temperature": 0}, timeout=20)
            return r.ok and bool(r.json().get("choices"))
        r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent", headers={"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"},
                          json={"contents": [{"parts": [{"text": "Reply with the single word OK"}]}], "generationConfig": {"maxOutputTokens": 50, "temperature": 0}}, timeout=20)
        return r.ok and bool(r.json().get("candidates"))
    except Exception: return False

def repair_ai(slot, force=False):
    """Returns (status, message): ok | fixed | failed | skip."""
    name, provider, _ = AI_SLOTS[slot]
    if not (GEMINI_KEY if provider == "gemini" else GROQ_KEY): return "skip", f"{name}: no key set"
    last = STATE.setdefault("repair_t", {})
    if not force and time.time() - last.get(slot, 0) < REPAIR_COOLDOWN: return "skip", f"{name}: repair ran recently"
    last[slot] = time.time()
    for m in _current_models(slot):                                   # maybe it still works (transient fault)
        if _probe_model(provider, m):
            if m != model_for(slot, ""): set_model(slot, m)
            ai_note(name, True); return "ok", f"{name}: working ({m}), no change"
    try: ids = list_models(provider)
    except Exception as e:
        msg = str(e)
        return "failed", f"{name}: " + ("API key rejected - replace it in Render env vars" if re.search(r"40[13]", msg) else f"cannot list provider models ({msg[:70]})")
    tried = []
    for m in rank_models(slot, ids)[:6]:
        if _probe_model(provider, m):
            old = model_for(slot, "") or (_current_models(slot) or ["?"])[0]; set_model(slot, m); ai_note(name, True)
            return "fixed", f"{name}: model {old} -> {m}"
        tried.append(m)
    return "failed", f"{name}: no working model found (tried {', '.join(tried) or 'none'}; {len(ids)} live models listed)"

def repair_all(manual=False):
    out = []
    for slot, (name, _, _) in AI_SLOTS.items():                          # limit guard: an AI near its quota gets a fresh model
        d = (STATE.get("ai_limits") or {}).get(name) or {}
        if d.get("rpd") is not None and d["rpd"] <= LIMIT_WARN_PCT and time.time() - d.get("t", 0) < 3600 or (manual and throttled(name)):
            st, msg = limit_fix(slot, f"{d.get('pct', 0):.0f}% quota left" if d else "rate limit"); out.append((st, msg))
            if st in ("fixed", "failed"):
                rp = STATE.setdefault("repairs", []); rp.append((time.time(), msg)); del rp[:-8]
    for slot, (name, _, _) in AI_SLOTS.items():
        d = (STATE.get("ai") or {}).get(name) or {}
        if manual or d.get("streak", 0) >= 1:
            st, msg = repair_ai(slot, force=manual); out.append((st, msg))
            if st in ("fixed", "failed"):
                rp = STATE.setdefault("repairs", []); rp.append((time.time(), msg)); del rp[:-8]
    return out

def _report_repairs(res):
    new = [(st, m) for st, m in res if st == "fixed" or (st == "failed" and time.time() - STATE.setdefault("rep_alert", {}).get(m[:20], 0) > 10800)]
    for st, m in new:
        if st == "failed": STATE["rep_alert"][m[:20]] = time.time()
    if new: send_alert("🛠 AI SELF-REPAIR\n" + "\n".join(("✅ " if st == "fixed" else "⚠️ ") + m for st, m in new), layer="alert")

def repair_async(name):
    slot = next((k for k, v in AI_SLOTS.items() if v[0] == name), None)
    if not slot or time.time() - STATE.setdefault("repair_t", {}).get(slot, 0) < REPAIR_COOLDOWN: return
    def run():
        try:
            st, msg = repair_ai(slot)
            if st in ("fixed", "failed"):
                rp = STATE.setdefault("repairs", []); rp.append((time.time(), msg)); del rp[:-8]; _report_repairs([(st, msg)])
        except Exception as e: log(f"repair err {e}")
    threading.Thread(target=run, daemon=True).start()

# ---------------- AI LIMIT GUARD (built into AI repair) ----------------
# Watches every AI call. Groq tells us how much of its quota is left (response headers); Gemini only says "429", so its calls are counted per minute.
# An AI near its limit is rested (other AIs serve meanwhile) and, if its daily quota is nearly gone or it keeps hitting 429, repair switches it to another live model (quotas are per model).
LIMIT_WARN_PCT = _efloat("AI_LIMIT_WARN_PCT", "15")      # act when this % (or less) of a quota is left
GEMINI_RPM = _eint("GEMINI_RPM", "10")                     # Gemini free-tier requests per minute; warns at 80% of it
LIMIT_SWITCH_COOLDOWN = 900
_LIM_RE = re.compile(r"429|rate.?limit|quota|too many|resource.?exhausted", re.I)

def _slot_of(name): return next((k for k, v in AI_SLOTS.items() if v[0] == name), None)

def _dur_s(v):
    """'2m59.56s' / '7.66s' / '1h2m' -> seconds."""
    try:
        t = 0.0
        for n, u in re.findall(r"([\d.]+)(ms|h|m|s)", str(v)): t += float(n) * {"h": 3600, "m": 60, "s": 1, "ms": 0.001}[u]
        return t
    except Exception: return 0.0

def throttled(name):
    return (STATE.get("ai_throttle") or {}).get(name, 0) > time.time()

def note_limits(name, r):
    """Called after every Groq reply: store how much quota is left and react when it is low."""
    try:
        h = r.headers
        def num(k):
            try: return float(h.get(k))
            except Exception: return None
        rq, rl, tq, tl = num("x-ratelimit-remaining-requests"), num("x-ratelimit-limit-requests"), num("x-ratelimit-remaining-tokens"), num("x-ratelimit-limit-tokens")
        if rl is None and tl is None: return
        rpd = (rq / rl * 100) if rq is not None and rl else None
        tpm = (tq / tl * 100) if tq is not None and tl else None
        pct = min(x for x in (rpd, tpm) if x is not None)
        reset = max(_dur_s(h.get("x-ratelimit-reset-requests")) if rpd is not None and rpd <= LIMIT_WARN_PCT else 0, _dur_s(h.get("x-ratelimit-reset-tokens")) if tpm is not None and tpm <= LIMIT_WARN_PCT else 0)
        STATE.setdefault("ai_limits", {})[name] = {"t": time.time(), "pct": pct, "rpd": rpd, "tpm": tpm, "reset": reset or 60, "model": model_for(_slot_of(name) or "", "")}
        if pct <= LIMIT_WARN_PCT: check_limit(name, f"only {pct:.0f}% of its {'daily requests' if rpd is not None and rpd <= LIMIT_WARN_PCT else 'per-minute tokens'} left")
    except Exception as e: log(f"limit note err {e}")

def note_call_rate(name):
    """Gemini gives no quota headers: count its calls in the last minute."""
    now = time.time(); c = STATE.setdefault("call_t", {}).setdefault(name, []); c.append(now); c[:] = [x for x in c if now - x < 60]
    if GEMINI_RPM and len(c) >= max(1, int(GEMINI_RPM * 0.8)): check_limit(name, f"{len(c)} calls in the last minute (limit ~{GEMINI_RPM})", reset=60)

def check_limit(name, why, reset=None):
    """An AI is near / at its limit: rest it so the others serve, and ask repair for a fresh model when the quota is nearly gone."""
    now = time.time(); d = (STATE.get("ai_limits") or {}).get(name) or {}
    hits = STATE.setdefault("lim_hits", {}).setdefault(name, []); hits.append(now); hits[:] = [x for x in hits if now - x < 600]
    wait = min(max(float(reset or d.get("reset") or 60), 30), 1800)
    if not throttled(name): STATE.setdefault("ai_throttle", {})[name] = now + wait
    daily_low = d.get("rpd") is not None and d["rpd"] <= LIMIT_WARN_PCT
    slot = _slot_of(name)
    if slot and (daily_low or len(hits) >= 3): limit_fix_async(slot, why)
    elif now - STATE.setdefault("lim_alert", {}).get(name, 0) > 1800:
        STATE["lim_alert"][name] = now
        send_alert(f"🟠 AI LIMIT: {name} is near its limit ({why}). It rests for {int(wait)}s; the other AIs serve meanwhile.", layer="alert")

def limit_fix(slot, why):
    """Switch the slot to another live model (separate quota). Returns (status, message)."""
    name, provider, _ = AI_SLOTS[slot]
    if not (GEMINI_KEY if provider == "gemini" else GROQ_KEY): return "skip", f"{name}: no key set"
    last = STATE.setdefault("lim_switch_t", {})
    if time.time() - last.get(slot, 0) < LIMIT_SWITCH_COOLDOWN: return "skip", f"{name}: switched recently"
    last[slot] = time.time()
    cur = (_current_models(slot) or [""])[0]
    try: ids = list_models(provider)
    except Exception as e: return "failed", f"{name}: near limit ({why}) but cannot list models ({str(e)[:60]})"
    for m in [x for x in rank_models(slot, ids) if x != cur][:6]:
        if _probe_model(provider, m):
            set_model(slot, m); (STATE.get("ai_limits") or {}).pop(name, None); (STATE.get("ai_throttle") or {}).pop(name, None); STATE.get("lim_hits", {}).pop(name, None)
            return "fixed", f"{name}: near its limit ({why}) -> switched model {cur or '?'} -> {m} (fresh quota)"
    return "failed", f"{name}: near its limit ({why}); no other working model, resting it until the quota resets"

def limit_fix_async(slot, why):
    def run():
        try:
            st, msg = limit_fix(slot, why)
            if st in ("fixed", "failed"):
                rp = STATE.setdefault("repairs", []); rp.append((time.time(), msg)); del rp[:-8]; send_alert("🛠 AI LIMIT FIX\n" + ("✅ " if st == "fixed" else "⚠️ ") + msg, layer="alert")
        except Exception as e: log(f"limit fix err {e}")
    threading.Thread(target=run, daemon=True).start()

def limit_lines():
    out = []
    for n in (BUY_AI_NAME,) + AI_NAMES:
        d = (STATE.get("ai_limits") or {}).get(n); g = (STATE.get("call_t") or {}).get(n)
        if throttled(n): out.append(f"🟠 {n}: resting {int((STATE['ai_throttle'][n] - time.time()))}s (near limit)")
        elif d and time.time() - d["t"] < 3600: out.append(f"{'🟡' if d['pct'] <= 2 * LIMIT_WARN_PCT else '🟢'} {n}: {d['pct']:.0f}% quota left")
        elif g and "Gemini" in n: out.append(f"🟢 {n}: {len([x for x in g if time.time() - x < 60])}/{GEMINI_RPM} calls this minute")
    return out

# ---------------- AI AWARENESS · HEALTH · DOCTOR ----------------
DOCTOR_SECONDS = _eint("DOCTOR_SECONDS", "900")      # AI health probe + doctor round (0 = off)
SAFE_ACTIONS = {
    "RUN_AUDIT": "run the self-audit and repair now",
    "REFRESH_CACHES": "clear price / verdict / market caches",
    "RELOAD_MARKETS": "reload exchange market data",
    "RESCAN_NOW": "run the pullback and momentum scans on the next loop",
    "PROBE_AI": "test all AI connections now",
    "REPAIR_AI": "find a working model for any failing AI and switch to it",
}
ACTION_COOLDOWN = 600

def _friendly_err(e):
    """Short, readable AI error (no 'HTTPSConnectionPool(host=...)' noise)."""
    s = str(e or "")
    if isinstance(e, requests.exceptions.Timeout) or "timed out" in s.lower():
        m = re.search(r"timeout=\(?(?:\d+, ?)?(\d+)", s); return f"timed out after {m.group(1) if m else '?'}s (provider too slow)"
    if isinstance(e, requests.exceptions.ConnectionError) or "connectionpool" in s.lower(): return "connection failed (network or provider unreachable)"
    return re.sub(r"\s+", " ", s)[:140]

def ai_note(name, ok, ms=0, err=None):
    d = STATE.setdefault("ai", {}).setdefault(name, {"ok": 0, "fail": 0, "streak": 0, "last_ok": 0, "last_err": "", "last_err_t": 0, "ms": 0})
    if ok: d["ok"] += 1; d["streak"] = 0; d["last_ok"] = time.time(); d["ms"] = int(ms)
    else:
        d["fail"] += 1; d["streak"] += 1; d["last_err"] = _friendly_err(err); d["last_err_t"] = time.time()
        if _LIM_RE.search(str(err or "")): check_limit(name, "rate limit hit")
        else: repair_async(name)                                   # any failure -> the AI's health state is off, so AI fix starts at once (own cooldown, no spam)

AI_NAMES = ("🧠 Groq · Qwen", "✨ Gemini", "⚡ Groq · GPT-OSS")     # the chat / doctor AIs; buy advice uses BUY_AI_NAME on its own

def ai_state(name):
    if not (GEMINI_KEY if "Gemini" in name else GROQ_KEY): return "⚪", "no key set"
    d = (STATE.get("ai") or {}).get(name)
    if not d: return "🟡", "not tested yet"
    if d["streak"] >= 3: return "🔴", f"DOWN x{d['streak']}"
    if d["streak"] > 0: return "🟡", f"failing x{d['streak']}"
    return "🟢", f"ok {d['ms']}ms · {d['ok']} ok/{d['fail']} fail"

def ai_probe():
    """Tiny live test of every AI voice; keeps the health table current."""
    def one(v):
        name, fn = v; t0 = time.time()
        try:
            out = fn([{"role": "user", "content": "Reply with the single word OK"}])
            ai_note(name, bool(out), (time.time() - t0) * 1000, None if out else "empty reply")
        except Exception as e: ai_note(name, False, err=e)
    voices = chat_voices()
    if voices:
        with CtxPool(max_workers=len(voices)) as ex: list(ex.map(one, voices))
    if GROQ_KEY:
        try: _buy_primary("Reply with the single word OK", 15)      # tests the primary alone so its health stays honest
        except Exception as _e: _swallow(_e)

def recent_errors(n=5, minutes=30):
    cut = time.time() - minutes * 60
    pat = re.compile(r"err|fail|exception|traceback|timeout|409|429", re.I)
    return [f"{time.strftime('%H:%M', time.gmtime(t))} {l[:110]}" for t, l in (STATE.get("logs") or []) if t >= cut and pat.search(l)][-n:]

def system_snapshot():
    L = [f"TIME {time.strftime('%Y-%m-%d %H:%M', time.gmtime())} UTC"]
    if PAPER["on"]: L.append("MODE: PAPER (virtual money; real prices; no real orders are sent)")
    try:
        bal = exchange.fetch_balance(); free = float(bal['free'].get('USDT', 0) or 0)
        coins = held_coins(bal); cv = sum(a * px for _, _, a, px in coins)
        L.append(f"ACCOUNT cash ${free:.2f} | coins ${cv:.2f} | total ${free + cv:.2f} | holdings: " + (", ".join(f"{c} ${a*px:.2f}" for _, c, a, px in coins) or "none"))
    except Exception as e: L.append(f"ACCOUNT unreadable: {str(e)[:70]}")
    try:
        d = daily_row()
        L.append(f"TODAY PnL {d['pnl']:+.2f} USDT (start equity ${d['start_equity']:.2f}, loss limit {DAILY_LOSS_LIMIT_PCT}%) | trading {'PAUSED' if BOT_PAUSED else 'active'} | breaker {'TRIPPED' if STATE['breaker'] else 'ok'}")
    except Exception as e: L.append(f"TODAY unreadable: {str(e)[:50]}")
    pl = []
    for p in get_positions():
        try: px = exchange.fetch_ticker(p['symbol'])['last']; pl.append(f"{p['symbol']} [{p.get('kind','?')}] entry {p['entry_price']:.6g} now {px:.6g} ({(px/p['entry_price']-1)*100:+.2f}%) stop {p['stop_loss']:.6g}")
        except Exception: pl.append(p['symbol'])
    L.append(f"POSITIONS {len(pl)}/{MAX_OPEN_POSITIONS}: " + ("; ".join(pl) or "none"))
    try:
        c = conn(); tr = [dict(r) for r in c.execute("SELECT * FROM trades ORDER BY ts DESC LIMIT 3")]; c.close()
        if tr: L.append("LAST TRADES " + "; ".join(f"{t['symbol']} {t['pnl']:+.2f} ({t['reason']})" for t in tr))
    except Exception as _e: _swallow(_e)
    bt = STATE.get("btc")
    L.append("BTC FILTER " + (f"RSI {bt[0]:.0f}, 1h {bt[1]:+.1f}%, {'BLOCKING buys' if STATE['btc_blocked'] else 'ok'}" if bt else "no data yet"))
    sc = STATE.get("scan") or {}
    for k, nm in (("pb", "PULLBACK SCAN"), ("mo", "MOMENTUM SCAN"), ("mo_buy", "MOMENTUM BUY"), ("ns", "BREAKOUT / BOUNCE / VERDICT")):
        x = sc.get(k); L.append(f"{nm} {_ago(x['t'])}: {x['status']}" if x else f"{nm} none yet")
    g = STATE.get("gates") or []
    if g:
        fails = {}
        for _, ok, fl in g:
            for f_ in (fl or []): fails[f_.split(" ")[0]] = fails.get(f_.split(" ")[0], 0) + 1
        L.append(f"GATES {sum(1 for x in g if x[1])}/{len(g)} passed; top blockers: " + ", ".join(f"{k}x{v}" for k, v in sorted(fails.items(), key=lambda kv: -kv[1])[:3]))
    m = STATE.get("monitor")
    if m and m.get("rows"): L.append("TOP MOMENTUM " + "; ".join(f"{r['sym'].split('/')[0]} M{r['score']} {('BUY-ADVICE' if _is_buy_advice(r) else r.get('why') or 'wait')}" for r in m["rows"][:3]))
    au = STATE.get("audit")
    L.append("AUDIT " + (f"{_ago(au['t'])}: {len(au['fixed'])} repaired, open: {'; '.join(au['open'][:3]) or 'none'}; {au.get('fixed_total', 0)} repairs total" if au else "not run yet"))
    now = time.time()
    L.append(f"HEALTH engine beat {int(now - STATE['hb_engine'])}s ago, telegram {int(now - STATE['hb_tg'])}s ago, errors {len(STATE['errors'])}/{BREAKER_ERRORS} in 10min, rate-limit hits {len(STATE['rl'])}/h")
    re_ = recent_errors()
    if re_: L.append("RECENT ERRORS " + " | ".join(re_))
    bs = STATE.get("buy_served")
    L.append(f"BUY-ADVICE: primary {BUY_AI_NAME} {ai_state(BUY_AI_NAME)[0]} {ai_state(BUY_AI_NAME)[1]}; last served by {bs[0] + ' ' + _ago(bs[1]) if bs else 'nobody yet'}")
    L.append("BACKUP AIs (take over buy advice if the primary is down) " + "; ".join(f"{n} {ai_state(n)[0]} {ai_state(n)[1]}" + (f" [{(STATE.get('ai') or {}).get(n, {}).get('last_err', '')[:60]}]" if ai_state(n)[0] != "🟢" and (STATE.get("ai") or {}).get(n) else "") for n in AI_NAMES))
    dc = STATE.get("doctor")
    if dc: L.append(f"LAST DOCTOR {_ago(dc['t'])}: {dc['status']} - {dc['summary'][:120]}")
    vt = STATE.get("votes") or []
    if vt: L.append("LAST BUY-AI DECISIONS " + " || ".join(f"{v[1].split('/')[0]} {v[2]} ({v[3][:80]})" for v in vt[-3:]))
    L.append("LESSONS LEARNED " + lessons_brief())
    L.append("RUNTIME " + runtime_facts())
    L.append("AI MODELS in use: " + ", ".join(f"{v[0]}={(model_for(k, '') or (_current_models(k) or ['?'])[0])}" for k, v in AI_SLOTS.items()))
    rp = STATE.get("repairs") or []
    if rp: L.append("AI REPAIRS " + " | ".join(f"{_ago(t)} {m[:90]}" for t, m in rp[-3:]))
    L.append(f"CONFIG pullback {'ON' if STRATEGY_PULLBACK else 'OFF'}, momentum {'ON' if STRATEGY_MOMENTUM else 'OFF'} (auto-buy {'ON' if MOMENTUM_AUTO_BUY else 'off'}), stop {STOP_LOSS_PCT}%, risk {RISK_PER_TRADE_PCT}%/trade, min trade ${MIN_TRADE_USDT}")
    try:
        ring = json.loads(kv_get("alert_ring", "[]") or "[]")[-3:]
        if ring: L.append("LAST ALERTS " + " | ".join(x.replace("\n", " ")[:90] for x in ring))
    except Exception as _e: _swallow(_e)
    return "\n".join(L)

_SNAP = {"t": 0, "s": ""}
def snapshot_cached(ttl=20):
    if time.time() - _SNAP["t"] > ttl:
        _SNAP["s"] = system_snapshot(); _SNAP["t"] = time.time()
    return _SNAP["s"]

def _as_engine(fn, *a):
    old = getattr(_L, "ctx", None); _L.ctx = None
    try: return fn(*a)
    finally: _L.ctx = old

def do_action(name):
    """Whitelisted, NON-TRADING repairs only. The AIs can never buy, sell, delete or edit code."""
    if name not in SAFE_ACTIONS: return f"{name}: not allowed"
    last = STATE.setdefault("act_t", {})
    if time.time() - last.get(name, 0) < ACTION_COOLDOWN: return f"{name}: skipped (ran {int((time.time()-last[name])/60)} min ago)"
    last[name] = time.time()
    try:
        if name == "RUN_AUDIT": _as_engine(audit_and_heal, False)
        elif name == "REFRESH_CACHES": _TICKS["t"] = 0; _VC.clear(); STATE["mk"] = None
        elif name == "RELOAD_MARKETS":
            _ENGINE_EX.load_markets(True); _UI_EX.set_markets(list(_ENGINE_EX.markets.values()))
        elif name == "RESCAN_NOW": STATE["force_scan"] = True
        elif name == "PROBE_AI": _as_engine(ai_probe)
        elif name == "REPAIR_AI":
            res = _as_engine(repair_all, True); _as_engine(_report_repairs, res)
            return "REPAIR_AI: " + ("; ".join(m for _, m in res) or "nothing to do")
        return f"{name}: done"
    except Exception as e: return f"{name}: failed ({str(e)[:60]})"

def _vote_actions(lists):
    n = len([l for l in lists if l is not None]); need = 1 if n <= 1 else 2
    count = {}
    for l in lists:
        for a in set(l or []): count[a] = count.get(a, 0) + 1
    return [a for a, c in count.items() if c >= need and a in SAFE_ACTIONS]

DOCTOR_SYSTEM = ("You are the system doctor of a Bitget spot trading bot (Python, Render, Telegram). You see a live snapshot. "
    "Judge the health of: the bot loop, scans, account, stops/audit, all three AIs, and the general system. "
    "Reply ONLY with JSON: {\"status\":\"OK|WARN|CRIT\",\"summary\":\"max 2 sentences\",\"problems\":[\"...\"],\"actions\":[],\"advice\":\"max 2 sentences for the owner\"}. "
    "actions may only contain these names: " + ", ".join(SAFE_ACTIONS) + " - include one only if it would really fix a problem you see; otherwise []. "
    + ARCH_KNOWLEDGE + "\n"
    "You cannot trade, change code or settings; anything else goes in advice. A BTC filter blocking buys, or no buy-advice coins, is normal, not a fault. "
    "The three AIs are used for fresh manual-buy screening only; the manual-buy screen requires at least two usable AI responses with a 7/10 or better consensus. Automatic trade strategies and DCA are not AI-controlled. Any AI service below the 90% health target should trigger safe model repair.")

def _parse_doctor(text):
    m = re.search(r"\{.*\}", text or "", re.S)
    try:
        d = json.loads(m.group(0)); st = str(d.get("status", "WARN")).upper()
        return {"status": st if st in ("OK", "WARN", "CRIT") else "WARN", "summary": str(d.get("summary", ""))[:300],
                "problems": [str(x)[:120] for x in (d.get("problems") or [])][:5],
                "actions": [str(x).upper().strip() for x in (d.get("actions") or [])][:5], "advice": str(d.get("advice", ""))[:300]}
    except Exception:
        return {"status": "WARN", "summary": (text or "no reply")[:200], "problems": [], "actions": [], "advice": ""}

def abnormal():
    now = time.time(); au = STATE.get("audit") or {}
    return bool(STATE["breaker"] or ping_problem() or any(now - x < BREAKER_WINDOW for x in STATE["errors"]) or len(STATE["rl"]) >= 3 or au.get("open")
                or now - STATE["hb_engine"] > 120 or now - STATE["hb_tg"] > 120 or recent_errors(1, 15)
                or ((GROQ_KEY or GEMINI_KEY) and all(ai_state(n)[0] in ("🔴", "⚪") for n in (BUY_AI_NAME,) + AI_NAMES) and any(ai_state(n)[0] == "🔴" for n in (BUY_AI_NAME,) + AI_NAMES)))   # abnormal only when NO AI is working

def ai_doctor(manual=False):
    voices = chat_voices()
    if not voices:
        if manual: send_alert("🤖 DOCTOR: no AI key set.")
        return
    if not manual:
        ok_v = [v for v in voices if ai_state(v[0])[0] != "🔴"] or voices
        STATE["doc_i"] = (STATE.get("doc_i", -1) + 1) % len(ok_v); i = STATE["doc_i"]
        voices = ok_v[i:] + ok_v[:i] + [v for v in voices if v not in ok_v]      # rotated start; every other AI is a fallback
    snap = system_snapshot()
    def ask(v):
        name, fn = v; t0 = time.time()
        try:
            r = fn([{"role": "system", "content": DOCTOR_SYSTEM}, {"role": "user", "content": snap}])
            ai_note(name, bool(r), (time.time() - t0) * 1000, None if r else "empty reply"); return (name, _parse_doctor(r), None)
        except Exception as e: ai_note(name, False, err=e); return (name, None, _friendly_err(e)[:80])
    if manual:
        with CtxPool(max_workers=len(voices)) as ex: res = list(ex.map(ask, voices))
    else:
        res = []
        for v in voices:                                   # one AI is enough: the next one takes over if this one fails
            res.append(ask(v))
            if res[-1][1]: break
    good = [(n, d) for n, d, e in res if d]
    if not good:
        send_alert("🤖 DOCTOR: no AI answered - " + "; ".join(f"{n}: {e}" for n, d, e in res), layer="alert"); return
    sev = {"OK": 0, "WARN": 1, "CRIT": 2}; worst = max((d["status"] for _, d in good), key=lambda x: sev[x])
    acts = _vote_actions([d["actions"] for _, d in good]); done = [do_action(a) for a in acts]
    summ = good[0][1]["summary"] if len(good) == 1 else "; ".join(f"{n.split(' ')[-1]}: {d['status']}" for n, d in good)
    STATE["doctor"] = {"t": time.time(), "status": worst, "summary": summ}
    if not manual and worst == "OK" and not done: return
    key = worst + "|" + "; ".join((STATE.get("audit") or {}).get("open", []))
    if not manual and not done and key == STATE.get("doc_key") and time.time() - STATE.get("doc_key_t", 0) < 10800: return   # same unresolved state: no repeat alert for 3h
    STATE["doc_key"], STATE["doc_key_t"] = key, time.time()
    out = [f"🤖 AI DOCTOR — {worst}"]
    for n, d in good:
        out.append(f"{n} [{d['status']}] {d['summary']}")
        out += [f"  • {x}" for x in d["problems"][:3]]
        if d["advice"]: out.append(f"  ➜ {d['advice']}")
    out += [f"🔧 {x}" for x in done] or ["🔧 no automatic fix needed"]
    out += [f"⚠️ {n}: {e}" for n, d, e in res if e]
    send_alert("\n".join(out), layer=None if manual else "alert")

def _doctor_bg():
    try:
        ai_probe(); _report_repairs(repair_all(False))               # failing AI -> try to repair it before the doctor looks
        if abnormal(): ai_doctor(False)
        else: STATE["doctor"] = {"t": time.time(), "status": "OK", "summary": "no anomalies (rule check)"}
    except Exception as e: log(f"doctor err {e}")

HEALTH_TARGET = 90  # AI and system repair/recovery target; not an entry pause threshold
ENTRY_HEALTH_FLOOR = 15  # only health-based threshold allowed to hold a process
HEALTH_CHECK_SECONDS = _eint("HEALTH_CHECK_SECONDS", "300")
HEALTH_HOLD_SECONDS = _eint("HEALTH_HOLD_SECONDS", "900")
HEALTH_REPAIR_COOLDOWN = _eint("HEALTH_REPAIR_COOLDOWN", "600")

def health_scores():
    """Deterministic 0-100 scores; unknown/stale components do not count as healthy."""
    now = time.time(); bot = 0; details = []
    if now - STATE.get("hb_engine", 0) < 120: bot += 20
    else: details.append("engine heartbeat stale")
    if now - STATE.get("hb_tg", 0) < 120: bot += 15
    else: details.append("Telegram heartbeat stale")
    try:
        ok, _ = _db_rows(_db_path())
        if ok: bot += 20
        else: details.append("database integrity check failed")
    except Exception: details.append("database health unknown")
    scan_limit = max(900, SCAN_SECONDS * 3)
    if STATE.get("scan_running") or (STATE.get("scan_finished") and now - STATE.get("scan_finished", 0) <= scan_limit): bot += 15
    else: details.append("scanner overdue")
    if not STATE.get("breaker") and len([t for t in STATE.get("errors", []) if now - t < 600]) < max(3, BREAKER_ERRORS // 2): bot += 15
    else: details.append("error rate or circuit breaker elevated")
    au = STATE.get("audit") or {}
    if au and now - au.get("t", 0) <= max(1800, AUDIT_SECONDS * 2) and not au.get("open"): bot += 10
    elif not au and now - STARTED < max(900, AUDIT_SECONDS * 2): bot += 10
    else: details.append("audit stale or unresolved issues")
    if getattr(exchange, "markets", None): bot += 5
    else: details.append("exchange markets not loaded")
    ai_ok = 0
    for name in AI_NAMES:
        d = (STATE.get("ai") or {}).get(name) or {}
        if d.get("last_ok", 0) and now - d.get("last_ok", 0) <= 1800 and not d.get("streak", 0): ai_ok += 1
    ai_score = round(ai_ok / max(1, len(AI_NAMES)) * 100)
    if bot < HEALTH_TARGET: STATE.setdefault("bot_low_since", None); STATE["bot_low_since"] = STATE["bot_low_since"] or now
    else: STATE["bot_low_since"] = None
    hold = bot < ENTRY_HEALTH_FLOOR  # only a critical score below 15% may hold new entries
    STATE.update(bot_health_score=bot, ai_health_score=ai_score,
                 bot_health_details=details, bot_health_hold=hold,
                 ai_health_hold=False)
    return bot, ai_score, details

def health_watchdog():
    """Below 90%, trigger safe repairs; process holds apply only below 15%."""
    now = time.time(); bot, ai, details = health_scores()
    if bot >= HEALTH_TARGET and ai >= HEALTH_TARGET: return
    if now - STATE.get("health_repair_t", 0) < HEALTH_REPAIR_COOLDOWN: return
    STATE["health_repair_t"] = now; repairs = []
    if ai < HEALTH_TARGET:
        try:
            ai_probe(); repairs.extend(_report_repairs(repair_all(False)) or [])
        except Exception as e: log(f"AI health repair failed: {str(e)[:100]}")
    if bot < HEALTH_TARGET:
        try:
            audit_and_heal(False)
        except Exception as e: log(f"bot health audit repair failed: {str(e)[:100]}")
        try:
            _TICKS["t"] = 0; _VC.clear(); STATE["mk"] = None
            _ENGINE_EX.load_markets(True); _UI_EX.set_markets(list(_ENGINE_EX.markets.values()))
        except Exception as e: log(f"bot market refresh repair failed: {str(e)[:100]}")
    msg = (f"🩺 HEALTH AUTO-HEAL: Bot {bot}/100 · AIs {ai}/100 (target {HEALTH_TARGET}%).\n"
           + ("Issues: " + "; ".join(details[:5]) + "\n" if details else "")
           + ("New entries are held only while bot health is below 15%.\n" if bot < ENTRY_HEALTH_FLOOR else "")
           + "Safe audit/model/cache/market recovery was triggered. Existing positions and protective management continue.")
    if msg != STATE.get("health_last_msg") or now - STATE.get("health_last_alert", 0) > 3600:
        send_alert(msg, layer="alert"); STATE["health_last_msg"] = msg; STATE["health_last_alert"] = now

def health_text():
    now = time.time(); L = ["🩺 HEALTH", "━━━━━━━━━━"]
    bot_score, ai_score, health_issues = health_scores()
    L.append(f"HEALTH SCORE · Bot {bot_score}/100 · AIs {ai_score}/100 · repair target {HEALTH_TARGET}% · critical hold below {ENTRY_HEALTH_FLOOR}%")
    if STATE.get("bot_health_hold"): L.append("⛔ New entries held: bot health is critically low (below 15%)")
    if ai_score < ENTRY_HEALTH_FLOOR: L.append("⛔ Fresh manual buys are held because AI health is critically low (below 15%)")
    L.append(f"Engine {'🟢' if now - STATE['hb_engine'] < 120 else '🔴'} beat {int(now - STATE['hb_engine'])}s ago · Telegram {'🟢' if now - STATE['hb_tg'] < 120 else '🔴'} {int(now - STATE['hb_tg'])}s")
    try:
        t0 = time.time(); exchange.fetch_ticker('BTC/USDT'); L.append(f"Bitget API 🟢 {int((time.time()-t0)*1000)}ms")
    except Exception as e: L.append(f"Bitget API 🔴 {str(e)[:60]}")
    pp = ping_problem(); lp = STATE.get("last_ping")
    L.append("UptimeRobot " + ("🔴 " + pp if pp else (f"🟢 last ping {int(now - lp)}s ago · {STATE.get('pings', 0)} pings" if lp else "⚪ not on Render / no ping yet")))
    L.append(f"Uptime {int((now - STARTED)/3600)}h{int((now - STARTED)/60)%60:02d}m · DB {'persistent' if DB_PERSISTENT else 'ephemeral (resets on deploy)'}")
    try: kv_get("x"); L.append("Database 🟢 ok")
    except Exception as e: L.append(f"Database 🔴 {str(e)[:50]}")
    L.append(f"Trading {'PAUSED' if BOT_PAUSED else 'active'} · breaker {'🛑 TRIPPED' if STATE['breaker'] else 'ok'} · errors {len(STATE['errors'])}/{BREAKER_ERRORS} · rate-limit {len(STATE['rl'])}/h")
    scan_age = int(now - STATE.get("scan_started", now)) if STATE.get("scan_running") else None
    L.append("Scanner " + (f"🟡 running {scan_age}s" if scan_age is not None else (f"🟢 last finished {int(now - STATE['scan_finished'])}s ago" if STATE.get("scan_finished") else "⚪ waiting for first cycle")))
    L.append("")
    L.append("AI HEALTH (any one working AI can serve buy advice)")
    bs = STATE.get("buy_served")
    if bs: L.append(f"Buy advice served by: {bs[0]} ({_ago(bs[1])})")
    for n in (BUY_AI_NAME,) + AI_NAMES:
        i, t = ai_state(n); L.append(f"{i} {n}: {t}")
        d = (STATE.get("ai") or {}).get(n)
        if d and d["streak"] > 0 and d["last_err"]: L.append(f"   ↳ {d['last_err']}")
    ll = limit_lines()
    if ll: L += ["AI LIMITS (auto-fix switches model near the limit)"] + ["  " + x for x in ll]
    au = STATE.get("audit"); dc = STATE.get("doctor")
    L.append("")
    L.append("Audit: " + (f"{_ago(au['t'])} · {len(au['fixed'])} repaired · {len(au['open'])} open" if au else "not run yet"))
    L.append("Doctor: " + (f"{_ago(dc['t'])} · {dc['status']} · {dc['summary'][:100]}" if dc else "not run yet"))
    re_ = recent_errors(4)
    if re_: L += ["", "Recent errors:"] + [f"  {x}" for x in re_]
    return "\n".join(L)

# ---------------- CHAT ----------------

def groq_voice(model, vname=None):
    def f(msgs):
        m = model() if callable(model) else model
        r = requests.post("https://api.groq.com/openai/v1/chat/completions", headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
                          json={"model": m, "messages": msgs, "temperature": 0.4, "max_tokens": 900}, timeout=20)
        note_limits(vname, r)
        if r.status_code == 429: raise RuntimeError("rate limit")
        if not r.ok: raise RuntimeError(_api_error(r))
        return (r.json()["choices"][0]["message"]["content"] or "").strip()
    return f

GEMINI_MODELS = [m.strip() for m in (os.getenv("GEMINI_MODEL", "") + ",gemini-3.8-flash,gemini-3.7-flash,gemini-3.6-flash").split(",") if m.strip()]   # gemini-2.5-flash and 2.0-flash are retired (404)

def gemini_voice():
    def f(msgs):
        sysm = "\n".join(m["content"] for m in msgs if m["role"] == "system")
        con = [{"role": "model" if m["role"] == "assistant" else "user", "parts": [{"text": m["content"]}]} for m in msgs if m["role"] != "system"]
        r = None; note_call_rate("✨ Gemini")
        for model in _current_models("gem"):
            r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent", headers={"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"},
                              json={"system_instruction": {"parts": [{"text": sysm}]}, "contents": con, "generationConfig": {"temperature": 0.4, "maxOutputTokens": 900}}, timeout=(10, 45))      # Gemini 3 thinks before it answers: 20 s was too short
            if r.ok or r.status_code not in (429, 404, 400, 503): break
        if r.status_code == 429: raise RuntimeError("rate limit")
        if not r.ok: raise RuntimeError(_api_error(r))
        return "".join(x.get("text", "") for x in ((r.json().get("candidates") or [{}])[0].get("content") or {}).get("parts") or []).strip()
    return f

def chat_voices():
    v = []
    if GROQ_KEY: v.append(("🧠 Groq · Qwen", groq_voice(lambda: model_for("qwen", os.getenv("QWEN_MODEL", "qwen/qwen3.8-27b")), "🧠 Groq · Qwen")))    # replaces Llama 3.3 70B (shut down 16 Aug 2026)
    if GEMINI_KEY: v.append(("✨ Gemini", gemini_voice()))
    if GROQ_KEY: v.append(("⚡ Groq · GPT-OSS", groq_voice(lambda: model_for("gpt", "openai/gpt-oss-20b"), "⚡ Groq · GPT-OSS")))
    return v

CHAT_WORDS = _eint("CHAT_WORDS", "40")
def _short(ans, words=None):
    """One short paragraph: markdown and headings removed, cut at ~40 words."""
    words = words or CHAT_WORDS
    t = re.sub(r"[*_#`>]+", "", str(ans or "")); t = re.sub(r"\s+", " ", t).strip()
    w = t.split(" ")
    return t if len(w) <= words else " ".join(w[:words]).rstrip(",;:") + " …"

def chat_pages():
    """Pages of the AI layer: page 0 is the welcome/help page, then one page per AI answer."""
    log_ = STATE.get("chat_log") or []
    if not log_:
        return [("", "", "Ask anything about the bot, the market or a coin (type SOL).\nOr give a command:\n  buy SOL (auto-size) · sell SOL · DCA SOL 5\n  positions · trades · plan · pnl\nOne short answer per AI; ◀ ▶ to read them.")]
    return log_

def alert_label(msg):
    m = str(msg).lstrip()
    if m.startswith("🔔 TRADE PROPOSAL"): return "🔔 TRADE ALERT — YES or NO waiting"
    if m.startswith(("🟢", "🔴", "💸", "✂️", "🧭", "🎯", "✅")): return "💹 Trade update"
    if m.startswith(("⛔", "🛑", "🩺", "❌", "⚠️", "♻️")): return "⚠️ Warning"
    return "🔔 Alert"

def chat_notice():
    try: chat_layer(text="🔒 ASK AI IS ACTIVE\nEvery other command and button is off. Type to the AIs, or press 🚪 Exit (or 💬 Ask AI) to leave.\n" + (f"📥 {STATE.get('unread', 0)} unread alert(s) are waiting in the inbox." if STATE.get("unread") else ""))
    except Exception as e: log(f"chat notice: {e}")

def chat_view():
    un = int(STATE.get("unread", 0) or 0)
    if STATE.get("chat_view") == "inbox":
        text, page, n = _alert_text(_ring_get(), STATE.get("inbox_page", 0)); STATE["inbox_page"] = page
        row = []
        if n > 1: row += [{"text": "◀" if page < n - 1 else "·", "callback_data": f"ip:{min(page + 1, n - 1)}"}, {"text": f"{page + 1}/{n}", "callback_data": f"ip:{page}"}, {"text": "▶" if page > 0 else "·", "callback_data": f"ip:{max(page - 1, 0)}"}]
        pr = prop_row()
        return text.replace("🔔 ALERTS", "📥 INBOX", 1), {"inline_keyboard": ([pr] if pr else []) + ([row] if row else []) + [[{"text": "↩ Back to AI", "callback_data": "ci:back"}, {"text": "🚪 Exit", "callback_data": "chat:exit"}]]}
    pg = chat_pages(); n = len(pg); i = min(max(int(STATE.get("chat_page", 0) or 0), 0), n - 1); STATE["chat_page"] = i
    q, name, text = pg[i]
    body = (f"You: {q[:90]}\n\n" if q else "") + (f"{name}\n" if name else "") + text[:900]
    row = []
    if n > 1: row += [{"text": "◀" if i > 0 else "·", "callback_data": f"cp:{max(i - 1, 0)}"}, {"text": f"{i + 1}/{n}", "callback_data": f"cp:{i}"}, {"text": "▶" if i < n - 1 else "·", "callback_data": f"cp:{min(i + 1, n - 1)}"}]
    ibtn = {"text": f"📥 Inbox ({un})" if un else "📥 Inbox", "callback_data": "ci:open"}
    pr = prop_row()
    kb = {"inline_keyboard": ([pr] if pr else []) + ([row] if row else []) + [[ibtn, {"text": "🧹 Clear", "callback_data": "chat:new"}], [{"text": "📋 Menu", "callback_data": "m:main"}, {"text": "🚪 Exit", "callback_data": "x:exit"}]]}
    pend = " · ⚠️ trade proposal waiting" if prop_pending() else ""
    return f"💬 AI ROOM" + (f" · {i + 1}/{n}" if n > 1 else "") + (f"\n📥 {un} new · latest: {STATE.get('last_label', '🔔 Alert')}{pend}" if un else "") + "\n" + body, kb

def chat_layer(repost=False, text=None):
    if SINGLE_SCREEN:
        STATE["view"] = "chat"; screen_render(transient=text); return
    """The third layer: one message at the very bottom, edited in place (or re-sent below the others when they moved)."""
    with _LAYER_LOCK:
        t, kb = chat_view()
        if text: t = text
        old = kv_get("chat_mid")
        if str(old or "").isdigit() and not repost:
            r = tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(old), "text": t[:4000], "reply_markup": kb}, quiet=True)
            if r.get("ok") or "not modified" in str(r.get("description", "")): return
        mid = raw_send(t, kb, silent=True)
        if mid:
            kv_set("chat_mid", mid)
            if str(old or "").isdigit(): tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)}, quiet=True)

def _repost_chat():
    if SINGLE_SCREEN: return
    if STATE.get("chat_mode"):
        try: chat_layer(repost=True)
        except Exception as e: log(f"chat repost: {e}")

def chat_enter():
    STATE["chat_mode"] = True; STATE["chat_page"] = 0; STATE["chat_view"] = "chat"
    if not SINGLE_SCREEN: STATE["unread"] = 0
    chat_layer(repost=True)

def chat_exit():
    if SINGLE_SCREEN:
        STATE["chat_mode"] = False; STATE["view"] = "out"; screen_render(); return
    STATE["chat_mode"] = False; had = int(STATE.get("unread", 0) or 0); STATE["unread"] = 0
    with _LAYER_LOCK:
        old = kv_get("chat_mid"); kv_set("chat_mid", "")
        if str(old or "").isdigit(): tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)}, quiet=True)
        if had: _resend_alerts(); _repost_display()          # the held alerts are on the Alerts layer again, in order

def db_view():
    """What the AIs can see of the bot's database: positions, recent trades, results per strategy, today's plan."""
    L = []
    try:
        pos = get_positions(); L.append("DB positions: " + ("; ".join(f"{p['symbol']} {p.get('kind') or 'pullback'} qty {float(p['quantity']):.6g} entry {float(p['entry_price']):.6g} stop {float(p['stop_loss']):.6g}" for p in pos) or "none"))
        c = conn()
        tr = [dict(r) for r in c.execute("SELECT * FROM trades ORDER BY ts DESC LIMIT 8")]
        L.append("DB last trades: " + ("; ".join(f"{r['symbol'].split('/')[0]} {r['pnl']:+.2f} ({str(r['reason'])[:14]})" for r in tr) or "none"))
        st = []
        for k in ("pullback", "momentum", "breakout", "bounce", "verdict", "ai"):
            rr = [r[0] for r in c.execute("SELECT pnl FROM trades WHERE kind=? ORDER BY ts DESC LIMIT 20", (k,)).fetchall()]
            if rr: st.append(f"{k} {len(rr)} trades net {sum(rr):+.2f} wins {sum(1 for x in rr if x > 0)}")
        c.close(); L.append("DB results by strategy: " + ("; ".join(st) or "no closed trades yet"))
    except Exception as e: L.append(f"DB read problem: {str(e)[:60]}")
    try: L.append("Today's strategies: " + " ".join(plan_text().split("\n")[:1])[:200])
    except Exception as _e: _swallow(_e)
    ms = STATE.get("mk_stats")
    if ms: L.append(f"Market: {str(ms)[:300]}")
    return "\n".join(L)

def coin_facts(text):
    """Live facts for coins named in a chat message (max 2): price, 1H and 4H picture, verdict and block flag."""
    out = []
    for w in dict.fromkeys(re.findall(r"[A-Za-z0-9]{2,10}", str(text))):
        b = w.upper()
        if b in STABLES or len(out) >= 2: continue
        sym = f"{b}/USDT"
        try:
            if sym not in exchange.markets or is_stock_token(b): continue
            x = entry_timing(sym, None, force=True); d, why = coin_verdict(x, x.get("change24")); fl = verdict_flag(x, x.get("change24")); t4 = x.get("tf4")
            out.append(f"{b}: price {x['price']:.6g}, 1H RSI {x['rsi']:.0f} MA5 {x['ma5']:.6g} MA10 {x['ma10']:.6g}, 24H {x['change24']:+.1f}%, volume x{(x.get('volx') or 0):.1f}"
                       + (f", 4H RSI {t4['rsi4']:.0f}" if t4 and t4.get("rsi4") is not None else "") + f", verdict {d} ({why})" + (f", BUYING BLOCKED: {fl}" if fl else ""))
        except Exception: continue
    return "\n".join(out)

_TRADE_RE = re.compile(r"^\s*(buy|sell|dca|add)\s+\$?([a-z][a-z0-9]{1,9})(?:\s*/\s*usdt)?(?:\s+\$?([0-9][0-9.,]*%?|all|max))?\s*$", re.I)
_TRADE_SKIP = {"LIST", "ALL", "COINS", "COIN", "TOKENS", "TOKEN", "AND", "VERDICT", "VERDICTS", "WATCH", "HOLD", "SELL", "BUY"}
def parse_trade_text(raw):
    """'buy SOL 5' / 'sell SOL 5' / 'sell SOL all' / 'DCA SOL 5' typed in the box -> (action, COIN, amount text or None); None for anything else."""
    m = _TRADE_RE.match(str(raw or ""))
    if not m or m.group(2).upper() in _TRADE_SKIP: return None
    a = m.group(1).lower(); return ("buy" if a == "add" else a), m.group(2).upper(), (m.group(3) or "").lower().replace(",", "") or None

def trade_text(tc, raw=""):
    """Run a typed trade command. AI votes are advisory; falling-knife and overbought safety checks remain blocking."""
    act, coin, amt = tc; sym = f"{coin}/USDT"; note = ""
    try:
        if act in ("buy", "dca"):
            v = ("all" if amt in ("all", "max") else (float(amt) if amt else None))
            if isinstance(v, float) and (not math.isfinite(v) or v <= 0): raise ValueError("Amount must be a positive USDT ceiling")
            held = any(p["symbol"] == sym for p in get_positions())
            if act == "dca" and not held: note = f"You hold no {coin} position, so there is nothing to DCA into. Use: buy {coin}"
            else:
                if APPROVAL_MODE and not held:
                    # Explicit owner-typed BUY overrides AI consensus; only hard market-safety checks may stop it.
                    if STATE.get("chat_mode"): chat_layer(text=f"💬 AI ROOM\nYou: {coin}\n\n⏳ AIs are reviewing {coin}…")
                    x = entry_timing(sym, None, force=True); verdict, why, n_ = trend_check(sym, x)
                    send_alert(f"🧠 AI opinion for {coin}/USDT: {verdict} ({n_}/3 responses).\n{why}\nYour explicit BUY overrides AI disagreement; falling-knife and overbought protections still apply. Requested ceiling: {'auto-sized' if v is None else f'${v:g}'}.", layer="alert")
                    _L.approved = True
                try: note = ("✅ Order sent. Result is in the Alerts layer." if execute_manual_buy(sym, v) else "⛔ Not bought. Reason is in the Alerts layer.")
                finally: _L.approved = False
        else:
            if not any(p["symbol"] == sym for p in get_positions()): note = f"You hold no {coin} position."
            else: sell_command(f"{coin} {amt}" if amt else coin); note = "Sell request sent. Result is in the Alerts layer." if amt else "Pick the amount on the Output layer."
    except StopIteration as e: note = str(e)
    except Exception as e:
        note = f"❌ {act.upper()} {coin} not executed: {str(e)[:160]}"; send_alert(note, layer="out")
    if STATE.get("chat_mode"):
        STATE.setdefault("chat_log", []).append((raw or f"{act} {coin} {amt or ''}".strip(), "🛠 Command", note)); del STATE["chat_log"][:-30]; STATE["chat_page"] = len(STATE["chat_log"]) - 1; chat_layer()
    elif note.startswith(("Add the", "You hold")): send_alert(note, layer="out")

def chat_room(text):
    voices = chat_voices()
    if not voices: STATE["chat_log"] = (STATE.get("chat_log") or []) + [(text, "", "No AI key set.")]; chat_layer(); return
    chat_layer(text=f"💬 AI ROOM\nYou: {text[:90]}\n\n⏳ asking {len(voices)} AIs…")
    facts = coin_facts(text)
    system = ("You are one of three AIs in the owner's crypto trading control room. You can SEE the bot live (snapshot and database view below) and the coins named. "
              f"Answer ALONE in at most {CHAT_WORDS} words, one short paragraph, with real numbers. Do not talk to or about the other AIs. For buy/sell/hold give: lean, one reason, one risk. "
              "Buying is blocked by the bot when a coin's verdict is FALLING KNIFE, SELL or OVERBOUGHT; a BUY verdict needs 1H and 4H both up with normal volume. "
              "The AIs are used for user-requested manual-buy screening only. Automatic trade scanning and strategy decisions belong to the bot, not the AIs. Automatic DCA is one add per holding cycle at a 4% pullback, only when the stop is at least 6% below entry and the coin is not a falling knife; downtrend alone is not a veto. Each add remains subject to whole-position and portfolio risk limits. Never promise profit. "
              "If a safe system fix would help, end with a line 'ACTION: NAME' using only: " + ", ".join(SAFE_ACTIONS) + ". Otherwise add no ACTION line.\n"
              f"{ARCH_KNOWLEDGE}\nLIVE SNAPSHOT:\n{snapshot_cached()}\n{db_view()}" + (f"\nCOINS ASKED ABOUT (live):\n{facts}" if facts else ""))
    try: tg_api("sendChatAction", {"chat_id": TG_CHAT_ID, "action": "typing"})
    except Exception as _e: _swallow(_e)
    hist = STATE.setdefault("chat_h", {})
    def ask(name, fn):
        t0 = time.time()
        try:
            msgs = [{"role": "system", "content": system}] + hist.get(name, [])[-6:] + [{"role": "user", "content": text}]     # each AI sees only its own earlier answers
            r = fn(msgs) or None; ai_note(name, bool(r), (time.time() - t0) * 1000, None if r else "empty reply")
            return (name, r, None)
        except Exception as e: ai_note(name, False, err=e); return (name, None, _friendly_err(e)[:120])
    results = [None] * len(voices)
    with CtxPool(max_workers=len(voices)) as ex:
        futures = [ex.submit(ask, name, fn) for name, fn in voices]
        for i, f in enumerate(futures): results[i] = f.result()
    votes = []; first = len(STATE.get("chat_log") or [])
    for name, ans, err in results:
        if err: note_error("chat", err); STATE.setdefault("chat_log", []).append((text, name, "⚠️ " + err))
        else:
            acts = [x.upper() for x in re.findall(r"ACTION:\s*\**\s*([A-Za-z_]+)", ans, re.I)]; votes.append(acts)
            ans = _short(re.sub(r"ACTION:\s*\**\s*[A-Za-z_]+\**", "", ans, flags=re.I))
            STATE.setdefault("chat_log", []).append((text, name, ans))
            h = hist.setdefault(name, []); h += [{"role": "user", "content": text}, {"role": "assistant", "content": ans}]; del h[:-8]
    cut = max(0, len(STATE["chat_log"]) - 30); del STATE["chat_log"][:cut]
    STATE["chat_page"] = min(max(0, first - cut), len(STATE["chat_log"]) - 1) if STATE["chat_log"] else 0      # opens on the first answer to this question
    chat_layer()
    acts = _vote_actions(votes)
    if acts: send_alert("🔧 AIs agreed on a safe fix:\n" + "\n".join(do_action(a) for a in acts), layer="alert")

# ---------------- MANUAL TRADE ADVISORY + EXECUTION ----------------
ADVICE_TTL = _eint("ADVICE_TTL", "900")
_ADV = {}
def manual_ai_comment(sym, t=None, force=False):
    """AI opinion is advisory only: it never authorizes, blocks or executes a manual trade.
    ONE opinion per coin (kept ADVICE_TTL seconds) is shared by Portfolio, buy alerts and reviews, so they can never disagree."""
    c = _ADV.get(sym)
    if c and not force and time.time() - c[0] < ADVICE_TTL: return c[1], c[2]
    r = _manual_ai_raw(sym, t)
    if not str(r[1]).startswith(("AI unavailable", "AI review unavailable")): _ADV[sym] = (time.time(), r[0], r[1])
    return r

def position_advice(sym):
    """(decision, rsi) for a held coin. The AI opinion decides; only when the AI is unavailable does the plain RSI/MA rule speak."""
    rule, rsi = verdict(sym)
    d, why = manual_ai_comment(sym)
    if str(why).startswith(("AI unavailable", "AI review unavailable")): return rule, rsi
    return d, rsi

def _manual_ai_raw(sym, t=None):
    if not GROQ_KEY:
        return "HOLD", "AI unavailable (missing Groq key); manual trading remains available."
    try:
        timing = entry_timing(sym, t)
        brief = coin_brief(sym, t, f"Entry timing model: {timing['label']} — {timing['reason']}. This is a user-requested manual-trade review. Assess current position/trade context.")
        prompt = ("You are a cautious spot-crypto analyst. Give an advisory decision only: BUY, SELL, or HOLD. "
                  "Do not place trades. Use only supplied data; explain one strongest reason and one key risk. "
                  'Return ONLY JSON: {"decision":"BUY|SELL|HOLD","reason":"max 35 words"}\n\n' + brief)
        raw = buy_ai(prompt, 25); obj = _json_obj(raw) or {}
        decision = str(obj.get("decision", "HOLD")).upper()
        if decision not in ("BUY", "SELL", "HOLD"): decision = "HOLD"
        return decision, str(obj.get("reason") or raw).strip()[:220]
    except Exception as e:
        return "HOLD", f"AI review unavailable: {str(e)[:120]}"

MANUAL_OVERBOUGHT_RSI = _efloat("MANUAL_OVERBOUGHT_RSI", "70")
def _dca_risk_budget(eq, free, price, entry, qty, stop):
    """Maximum DCA notional while keeping the WHOLE position inside per-trade and portfolio risk."""
    try:
        eq, free, price, entry, qty, stop = map(float, (eq, free, price, entry, qty, stop)); free = _usable_free(free)
        if not all(math.isfinite(v) for v in (eq, free, price, entry, qty, stop)) or min(eq, free, price, entry, qty, stop) <= 0 or price <= stop:
            return 0.0
        portfolio_risk = portfolio_downside_risk_usdt()
        if portfolio_risk is None:
            return 0.0
        current_pos_risk = max(0.0, (entry - stop) * qty)
        other_risk = max(0.0, portfolio_risk - current_pos_risk)
        # Risk added by a buy at `price`, measured against the existing (never widened) stop.
        risk_per_notional = (price - stop) / price
        if risk_per_notional <= 0:
            return 0.0
        trade_room = eq * RISK_PER_TRADE_PCT / 100.0 - current_pos_risk
        portfolio_room = eq * MAX_PORTFOLIO_DOWNSIDE_RISK_PCT / 100.0 - other_risk - current_pos_risk
        risk_room = min(trade_room, portfolio_room)
        if risk_room <= 0:
            return 0.0
        position_room = eq * MAX_TRADE_PCT_OF_EQUITY / 100.0 - qty * price
        exposure_room = _available_new_exposure(eq)
        budget = min(risk_room / risk_per_notional, position_room, exposure_room, free)
        return max(0.0, math.floor(budget * 100) / 100)
    except Exception as e:
        log(f"DCA whole-position risk sizing failed closed: {str(e)[:100]}")
        return 0.0

def _dca_recovery_ok(sym, ticker, price, entry, require_pullback=True):
    """A downtrend alone is not a DCA veto; reject falling knives and require stabilisation."""
    x = entry_timing(sym, ticker, force=True)
    if any(x.get(k) is None for k in ("rsi", "ma5", "ma10", "price", "change24")):
        return False, x, "fresh 1H technical data unavailable"
    rsi = float(x["rsi"])
    if not 30 <= rsi <= 70:
        return False, x, f"RSI {rsi:.1f} is outside the 30-70 safety range"
    flag = verdict_flag(x, x.get("change24"))
    if flag == "FALLING KNIFE":
        return False, x, "FALLING KNIFE"
    if flag == "OVERBOUGHT":
        return False, x, "OVERBOUGHT"
    # A small reclaim or non-collapsing price action is enough; a broad downtrend is not itself disqualifying.
    stabilising = float(price) >= float(x["ma5"]) * 0.985 or rsi >= 40
    if not stabilising:
        return False, x, "price/RSI has not shown stabilisation yet"
    pullback = (float(entry) - float(price)) / float(entry) * 100 if entry > 0 else 0.0
    if require_pullback and pullback < DCA_TRIGGER_PCT:
        return False, x, f"weighted-average-entry pullback is only {pullback:.2f}% (required trigger: {DCA_TRIGGER_PCT:g}%)"
    return True, x, f"{pullback:.2f}% pullback; coin is not classified as a falling knife"

def _unwind_dca_addition(sym, add_qty, old_position, fill_price, fee=0.0, fee_estimated=False, source="DCA"):
    """Sell only the add-on where possible; never intentionally cancel the original stop."""
    old_qty = float(old_position.get("quantity") or 0)
    old_stop = float(old_position.get("stop_loss") or 0)
    sold = 0.0
    try:
        base = sym.split("/")[0]
        bal = exchange.fetch_balance() or {}
        free_base = float((bal.get("free") or {}).get(base, 0) or 0)
        q = float(exchange.amount_to_precision(sym, min(float(add_qty), free_base)))
        if q > 0:
            sell_order = exchange.create_market_sell_order(sym, q)
            sx, sf, _ = fill_info(sell_order, sym, 0.0)
            if sx and sf:
                sold = min(float(add_qty), float(sf))
                pnl = (float(sx) - float(fill_price)) * sold
                if sold > 0:
                    log_trade(sym, fill_price, sx, sold, pnl, f"{source} safety unwind", pnl, 0.0, 0.0, True, True, "dca_unwind")
                    record_pnl(pnl)
    except Exception as e:
        log(f"{source} unwind {sym}: {str(e)[:140]}")
    residual = max(0.0, float(add_qty) - sold)
    if residual > max(1e-12, float(add_qty) * 1e-8):
        add_position(sym, fill_price, residual, old_stop, kind=old_position.get("kind") or "manual",
                     entry_fee_usdt=float(fee or 0) * residual / max(float(add_qty), 1e-18),
                     entry_fee_estimated=fee_estimated)
        update_position(sym, dca_done=1, last_dca_at=int(time.time()))
        combined = next((z for z in get_positions() if z.get("symbol") == sym), None)
        protected = bool(combined and replace_stop_safely(sym, float(combined["quantity"]), old_stop))
        if not protected and combined:
            protected = bool(ensure_stop(combined))
        send_alert(f"🚨 {source} {sym}: add-on unwind incomplete; {residual:.8g} residual units remain. Combined-position stop {'verified' if protected else 'NOT VERIFIED'}. Check Bitget immediately.", layer="alert")
    else:
        # Reconfirm the original stop after the add-on is unwound. Reinstall safely if necessary.
        original_stop_ok = stop_open(sym, old_qty, old_stop)
        if original_stop_ok is not True:
            original_stop_ok = bool(replace_stop_safely(sym, old_qty, old_stop))
        if original_stop_ok is not True:
            send_alert(f"🚨 {source} {sym}: add-on was unwound, but the original {old_qty:.8g} stop at {old_stop:.8g} could not be re-verified. Check Bitget immediately.", layer="alert")
        else:
            send_alert(f"⚠️ {source} {sym}: add-on was fully unwound because the combined-position stop could not be verified. Original position and stop remain protected.", layer="alert")
    return residual <= max(1e-12, float(add_qty) * 1e-8)

def execute_manual_buy(sym, amount_usdt=None):
    """Owner-directed fresh BUY or manual DCA; hard health, technical, wallet and risk controls always apply."""
    with EXEC_LOCK:
        if not trading_allowed():
            raise ValueError("Buying is locked: bot paused, circuit breaker tripped, daily loss limit reached, or risk valuation unavailable")
        if not market_is_active_spot_usdt(sym):
            raise ValueError(f"{sym} is not confirmed as an active Bitget spot USDT crypto market")
        cur = next((p for p in get_positions() if p["symbol"] == sym), None)
        if not cur and not getattr(_L,"qualified_buy",False):
            ready,qreason=qualification_gate(sym,"manual")
            if ready:
                raise ValueError("BUY verdict is valid. Open Coin Analysis and tap Mark BUY for execution; the bot will then queue it and recheck funds and risk.")
            raise ValueError(f"Fresh manual BUY is not executable yet: {qreason}. After a BUY verdict appears, mark it from Coin Analysis to queue execution.")
        if APPROVAL_MODE and not cur and not getattr(_L, "approved", False):
            raise ValueError("manual buying is disabled in approval mode. Turn off Ask me YES/NO to place an owner-directed manual BUY; DCA into a held coin remains available.")
        if not cur and len(get_positions()) >= MAX_OPEN_POSITIONS:
            raise ValueError(f"Maximum open positions reached ({MAX_OPEN_POSITIONS})")
        bot_health, ai_health, _ = health_scores()
        if bot_health < ENTRY_HEALTH_FLOOR:
            raise ValueError(f"Entry blocked: bot health is critically low at {bot_health}/100; minimum allowed is {ENTRY_HEALTH_FLOOR}/100. Existing positions and protective exits remain active.")
        if not cur and ai_health < ENTRY_HEALTH_FLOOR:
            raise ValueError(f"Fresh manual BUY blocked: AI health is critically low at {ai_health}/100; minimum allowed is {ENTRY_HEALTH_FLOOR}/100.")
        if cur:
            # /DCA is only valid for an actual wallet holding, not a stale database row.
            base = sym.split("/")[0]
            wallet = exchange.fetch_balance() or {}
            wallet_total = float((wallet.get("total") or {}).get(base, 0) or 0)
            if wallet_total <= 0:
                raise ValueError(f"DCA blocked: Bitget wallet does not currently show a {base} holding")
            old_entry = float(cur.get("entry_price") or 0)
            old_qty = float(cur.get("quantity") or 0)
            old_stop = float(cur.get("stop_loss") or 0)
            if min(old_entry, old_qty, old_stop) <= 0:
                raise ValueError("DCA blocked: existing position entry, quantity or protective stop is invalid")
            if int(cur.get("dca_done") or 0):
                raise ValueError("DCA blocked: this coin has already used its one DCA for the current holding cycle")
            if old_stop > old_entry * (1 - DCA_MIN_STOP_PCT / 100.0):
                raise ValueError(f"DCA blocked: stop must be at least {DCA_MIN_STOP_PCT:g}% below entry before the {DCA_TRIGGER_PCT:g}% DCA trigger")
        t = exchange.fetch_ticker(sym) or {}
        price = float(t.get("last") or 0)
        if price <= 0:
            raise ValueError("Live price unavailable")
        if t.get("percentage") is None:
            raise ValueError("Manual BUY blocked: Bitget 24h price-change data is unavailable")
        timing = entry_timing(sym, t, force=True)
        required = ("rsi", "price", "ma5", "ma10", "change24")
        if any(timing.get(k) is None for k in required):
            raise ValueError("Manual BUY blocked: insufficient fresh 1h technical data to verify falling-knife and overbought protections")
        flag = verdict_flag(timing, timing.get("change24"))
        if flag in ("FALLING KNIFE", "OVERBOUGHT"):
            advice, advice_reason = manual_ai_comment(sym, t)
            send_alert(f"⛔ BUY BLOCKED: {sym} is flagged {flag}\nRSI {float(timing.get('rsi')):.0f} · 24H {float(timing.get('change24') or 0):+.1f}% · price {price:.8g}\nAI view: {advice} — {advice_reason}\nThis safety block also applies to DCA. Reassess after the condition clears.", layer="alert")
            return False
        if float(timing.get("rsi") or 0) >= MANUAL_OVERBOUGHT_RSI:
            advice, advice_reason = manual_ai_comment(sym, t)
            send_alert(f"⛔ MANUAL BUY BLOCKED: {sym}\nReason: 1h RSI {float(timing['rsi']):.1f} is at/above the overbought threshold ({MANUAL_OVERBOUGHT_RSI:.0f}).\nPrice: {price:.8g}\nAI view: {advice} — {advice_reason}\nWait for RSI to cool and reassess.", layer="alert")
            return False
        if cur:
            if price <= old_stop:
                raise ValueError(f"DCA blocked: live price {price:.8g} is at/below existing protective stop {old_stop:.8g}")
            recovery, timing, why = _dca_recovery_ok(sym, t, price, old_entry, require_pullback=True)
            if not recovery:
                raise ValueError(f"DCA blocked: {why}")
            original_stop = stop_open(sym, old_qty, old_stop)
            if original_stop is not True:
                raise ValueError("DCA blocked: the exact existing exchange stop is not currently verified for the original position")
        else:
            # AI consensus is advisory for explicit owner-directed fresh buys; safety and risk rules are not.
            try:
                ai_verdict, ai_reason, ai_count = trend_check(sym, timing)
            except Exception as e:
                ai_verdict, ai_reason, ai_count = "UNCLEAR", f"AI screening unavailable: {str(e)[:100]}", 0
            send_alert(f"🧠 MANUAL BUY AI REVIEW: {sym}\nOpinion: {ai_verdict} · {ai_count}/3 AI responses\n{ai_reason}\nAI disagreement does not override the bot's technical, health, balance, stop or risk controls.", layer="alert")
        bal = exchange.fetch_balance() or {}
        free = float((bal.get("free") or {}).get("USDT", 0) or 0)
        manual_all = isinstance(amount_usdt, str) and amount_usdt.strip().lower() in ("all", "max")
        if manual_all and cur:
            raise ValueError("ALL is available for a fresh owner-directed BUY; DCA remains limited by whole-position risk controls")
        eq = equity()
        manual_room = manual_reserve_room(free)
        if cur:
            add_cap = _dca_risk_budget(eq, free, price, old_entry, old_qty, old_stop)
        else:
            add_cap = risk_position_budget(eq, free, STOP_LOSS_PCT, INITIAL_ENTRY_RISK_PCT)
        requested = (free if manual_all else (float(amount_usdt) if amount_usdt is not None else (float(add_cap) if cur else DEFAULT_TRADE_USDT)))
        if not math.isfinite(requested) or requested <= 0:
            raise ValueError("Requested USDT amount must be a positive finite number")
        # ALL/MAX is a request ceiling, never a bypass of per-cycle risk sizing or the protected reserve.
        spend_cap = min(add_cap, manual_room, free)
        if amount_usdt is None and not cur:
            spend = default_trade_budget(free, add_cap, manual_room)
        else:
            spend = math.floor(min(requested, spend_cap, free) * 100) / 100
        if spend < MIN_ORDER_USDT:
            raise ValueError(f"Risk limit leaves less than the minimum order (${MIN_ORDER_USDT:.2f}); requested ${requested:.2f}, risk-approved ${spend:.2f}")
        # Final live recheck immediately before the order while EXEC_LOCK is held.
        live_t = exchange.fetch_ticker(sym) or {}
        live_price = float(live_t.get("last") or 0)
        if live_price <= 0:
            raise ValueError("DCA/BUY blocked: final live price unavailable")
        if cur:
            if old_stop > old_entry * (1 - DCA_MIN_STOP_PCT / 100.0):
                raise ValueError(f"DCA blocked: protective stop is not at least {DCA_MIN_STOP_PCT:g}% below entry")
            if live_price <= old_stop:
                raise ValueError("DCA blocked: final live price is at/below the existing protective stop")
            ok, live_x, why = _dca_recovery_ok(sym, live_t, live_price, old_entry, require_pullback=True)
            if not ok:
                raise ValueError(f"DCA blocked on final recheck: {why}")
            bal = exchange.fetch_balance() or {}
            free = float((bal.get("free") or {}).get("USDT", 0) or 0)
            eq = equity()
            final_cap = min(_dca_risk_budget(eq, free, live_price, old_entry, old_qty, old_stop), manual_reserve_room(free))
            spend = math.floor(min(spend, final_cap, free) * 100) / 100
            if spend < MIN_ORDER_USDT:
                raise ValueError("DCA blocked on final balance/exposure/whole-position-risk recheck")
            if stop_open(sym, old_qty, old_stop) is not True:
                raise ValueError("DCA blocked: original exchange stop is no longer verified")
        else:
            bot_health, ai_health, _ = health_scores()
            if bot_health < ENTRY_HEALTH_FLOOR or ai_health < ENTRY_HEALTH_FLOOR:
                raise ValueError(f"Fresh manual BUY blocked on final health recheck: bot {bot_health}/100, AI {ai_health}/100; neither may be below {ENTRY_HEALTH_FLOOR}/100")
            timing = entry_timing(sym, live_t, force=True)
            if any(timing.get(k) is None for k in ("rsi", "ma5", "ma10", "change24")) or verdict_flag(timing, timing.get("change24")) in ("FALLING KNIFE", "OVERBOUGHT") or float(timing.get("rsi") or 0) >= MANUAL_OVERBOUGHT_RSI:
                raise ValueError("Manual BUY blocked on final technical safety recheck")
            bal = exchange.fetch_balance() or {}
            free = float((bal.get("free") or {}).get("USDT", 0) or 0)
            final_manual_room = manual_reserve_room(free)
            final_cap = min(risk_position_budget(equity(), free, STOP_LOSS_PCT, INITIAL_ENTRY_RISK_PCT), final_manual_room)
            spend = math.floor(min(spend, final_cap, free) * 100) / 100
            if spend < MIN_ORDER_USDT:
                raise ValueError("Manual BUY blocked on final balance/exposure/risk recheck")
        order = place_market_buy(sym, spend)
        px, filled, base_fee = fill_info(order, sym, spend / live_price)
        qty = max(0.0, float(filled) - float(base_fee or 0))
        if qty <= 0:
            raise RuntimeError("Exchange returned no net filled quantity; position not recorded")
        entry_fee, fee_estimated = order_fee_usdt(order, sym, px, filled, with_meta=True)
        if cur:
            combined_qty = old_qty + qty
            combined_avg = (old_entry * old_qty + float(px) * qty) / combined_qty
            if cur.get("kind") == "manual":
                proposed_stop = min(combined_avg * (1 - STOP_LOSS_PCT / 100), px * 0.999)
            else:
                dist = (old_entry - old_stop) / old_entry if old_entry > 0 else STOP_LOSS_PCT / 100
                d_ = dist if 0.002 < dist < 0.5 else STOP_LOSS_PCT / 100
                proposed_stop = min(combined_avg * (1 - d_), px * (1 - d_))
            sl = max(old_stop, proposed_stop)  # never widen the existing protective stop
            if sl >= px:
                _unwind_dca_addition(sym, qty, cur, px, entry_fee, fee_estimated, "MANUAL DCA")
                raise RuntimeError("DCA fill would leave the protective stop at/above market; add-on unwind attempted")
            # Verify the WHOLE resulting position's risk before accepting the new stop.
            total_portfolio_risk = portfolio_downside_risk_usdt()
            current_risk = max(0.0, (old_entry - old_stop) * old_qty)
            other_risk = max(0.0, (float(total_portfolio_risk) - current_risk)) if total_portfolio_risk is not None else float("inf")
            combined_risk = max(0.0, (combined_avg - sl) * combined_qty)
            if total_portfolio_risk is None or combined_risk > eq * RISK_PER_TRADE_PCT / 100.0 + 1e-8 or other_risk + combined_risk > eq * MAX_PORTFOLIO_DOWNSIDE_RISK_PCT / 100.0 + 1e-8:
                _unwind_dca_addition(sym, qty, cur, px, entry_fee, fee_estimated, "MANUAL DCA")
                raise RuntimeError("DCA blocked after fill: combined-position downside would exceed the 0.5% per-trade or portfolio risk limit; add-on unwind attempted")
            stop_ok = False
            try:
                stop_ok = bool(replace_stop_safely(sym, combined_qty, sl))
            except Exception as e:
                log(f"manual DCA stop replacement {sym}: {str(e)[:120]}")
            if not stop_ok:
                _unwind_dca_addition(sym, qty, cur, px, entry_fee, fee_estimated, "MANUAL DCA")
                raise RuntimeError("DCA add-on unwound/rollback attempted because the combined-quantity exchange stop could not be verified")
            # Persist the combined position only after the replacement stop is confirmed.
            add_position(sym, px, qty, sl, kind=cur.get("kind") or "manual", entry_fee_usdt=entry_fee, entry_fee_estimated=fee_estimated)
            update_position(sym, dca_done=1, last_dca_at=int(time.time()))
            now_p = next(z for z in get_positions() if z["symbol"] == sym)
            qty = float(now_p["quantity"]); avg = float(now_p["entry_price"])
            send_alert(f"🟢 MANUAL DCA ADDED: {sym}\nAdded ${_spent(order, spend):.2f} @ {px:.8g}\nCombined position {qty:.8g}; average entry {avg:.8g}\nExchange stop verified for full combined quantity at {sl:.8g}. One DCA marked used for this holding cycle.", layer="alert")
        else:
            sl = px * (1 - STOP_LOSS_PCT / 100)
            add_position(sym, px, qty, sl, kind="manual", entry_fee_usdt=entry_fee, entry_fee_estimated=fee_estimated)
            now_p = next(z for z in get_positions() if z["symbol"] == sym)
            stop_ok = bool(ensure_stop(now_p))
            if not stop_ok:
                send_alert(f"🚨 PROTECTIVE STOP NOT VERIFIED for {sym}. Fresh buy is recorded but exchange protection is unconfirmed. Check Bitget immediately.", layer="alert")
            avg = px
            send_alert(f"🟢 MANUAL BUY SYNCED: {sym}\nSpent ${_spent(order, spend):.2f} @ {px:.8g}\nExchange stop {'verified' if stop_ok else 'NOT VERIFIED'} at {sl:.8g}.", layer="alert")
    advice, advice_reason = manual_ai_comment(sym, live_t, force=True)
    if cur:
        send_alert(f"🧠 Post-DCA AI view: {advice} — {advice_reason}. Informational only; all purchase and protection gates were enforced by the bot.", layer="alert")
    else:
        send_alert(f"🧠 Post-buy AI view: {advice} — {advice_reason}.", layer="alert")
    return True

def watch_coin(sym, status="WATCH", reason="", price=None, change_pct=None, rsi=None, ma5=None, ma10=None, stopped=False):
    """Persist a coin for minute-by-minute recovery monitoring; this never buys by itself."""
    now = int(time.time()); base = sym.split("/")[0].upper()
    c = conn()
    c.execute("""INSERT INTO coin_watch(symbol,status,reason,price,change_pct,rsi,ma5,ma10,last_seen,stopped_at)
                 VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET
                 status=excluded.status, reason=excluded.reason, price=COALESCE(excluded.price,coin_watch.price),
                 change_pct=COALESCE(excluded.change_pct,coin_watch.change_pct), rsi=COALESCE(excluded.rsi,coin_watch.rsi),
                 ma5=COALESCE(excluded.ma5,coin_watch.ma5), ma10=COALESCE(excluded.ma10,coin_watch.ma10),
                 last_seen=excluded.last_seen, stopped_at=CASE WHEN excluded.stopped_at>0 THEN excluded.stopped_at ELSE coin_watch.stopped_at END""",
              (f"{base}/USDT", status, str(reason)[:180], price, change_pct, rsi, ma5, ma10, now, now if stopped else 0))
    c.execute("DELETE FROM coin_watch WHERE last_seen < ? AND stopped_at=0 AND symbol NOT IN (SELECT symbol FROM positions)", (now-30*86400,))
    c.commit(); c.close()

def tracked_coins_pass():
    """Refresh watched/held/stopped coins once a minute; classify breakdowns separately from recoveries."""
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM coin_watch ORDER BY stopped_at DESC,last_seen DESC LIMIT 30")]; c.close()
    held = {p["symbol"] for p in get_positions()}
    for sym in held:
        if not any(r["symbol"] == sym for r in rows): rows.append({"symbol": sym})
    for row in rows:
        sym = row.get("symbol")
        if not sym: continue
        try:
            if not market_is_active_spot_usdt(sym):
                watch_coin(sym, "INACTIVE", "Market no longer active/tradable")
                continue
            t = exchange.fetch_ticker(sym) or {}; x = entry_timing(sym, t, force=True)
            price, rsi, ma5, ma10 = (x.get(k) for k in ("price", "rsi", "ma5", "ma10"))
            chg = x.get("change24")
            if any(v is None for v in (price, rsi, ma5, ma10)):
                status, reason = "DATA GAP", "Insufficient fresh 1H data; no recovery decision"
            elif verdict_flag(x, chg) == "FALLING KNIFE" or (price < ma10 and rsi < 40):
                status, reason = "BREAKDOWN", "Weak structure / falling-knife risk; do not average down"
            elif price > ma5 > ma10 and 45 <= rsi <= 65:
                status, reason = "RECOVERY", "Price reclaimed MA5 and MA10 with RSI in recovery range"
            elif price > ma10 and 40 <= rsi <= 65:
                status, reason = "PULLBACK", "Above MA10; waiting for stronger recovery confirmation"
            else:
                status, reason = "DOWNTREND", "No confirmed recovery structure yet"
            watch_coin(sym, status, reason, price, chg, rsi, ma5, ma10)
        except Exception as e:
            log(f"tracked coin refresh {sym}: {str(e)[:100]}")

def _watch_status_rows():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT status FROM coin_watch")]; c.close(); return rows

def tracked_coins_text():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM coin_watch ORDER BY CASE status WHEN 'RECOVERY' THEN 0 WHEN 'PULLBACK' THEN 1 WHEN 'BREAKDOWN' THEN 2 ELSE 3 END, last_seen DESC LIMIT 30")]; c.close()
    if not rows: return "👀 TRACKED COINS / RECOVERIES\nNo coins tracked yet. Stopped-out coins and open positions are added automatically."
    lines = [f"👀 TRACKED COINS / RECOVERIES · {len(rows)}", "━━━━━━━━━━━━━━━━━━"]
    for r in rows:
        age = max(0, int(time.time()-int(r.get("last_seen") or 0)))
        lines.append(f"{r['symbol'].split('/')[0]} · {r.get('status') or 'WATCH'} · ${float(r.get('price') or 0):.6g} · RSI {float(r.get('rsi') or 0):.0f} · {age}s ago")
        lines.append(f"  {str(r.get('reason') or '')[:120]}")
    lines.append("FALLING KNIFE = blocked · a downtrend alone does not block DCA or buyback")
    return "\n".join(lines)

def auto_dca_pass():
    """One automatic DCA per holding cycle at -4%, only while its stop remains at or below -6%."""
    if not AUTO_DCA_ENABLED or not trading_allowed(): return
    try:
        bot_health, _, _ = health_scores()
    except Exception:
        return
    if bot_health < ENTRY_HEALTH_FLOOR: return
    for pos in get_positions():
        sym = pos["symbol"]
        if int(pos.get("dca_done") or 0): continue
        try:
            if not market_is_active_spot_usdt(sym): continue
            t = exchange.fetch_ticker(sym) or {}; price = float(t.get("last") or 0)
            entry = float(pos.get("entry_price") or 0); qty0 = float(pos.get("quantity") or 0); stop = float(pos.get("stop_loss") or 0)
            if min(price, entry, qty0, stop) <= 0 or price <= stop: continue
            if stop > entry * (1 - DCA_MIN_STOP_PCT / 100.0): continue
            if stop_open(sym, qty0, stop) is not True: continue
            pullback = (entry-price)/entry*100
            if pullback < DCA_TRIGGER_PCT: continue
            ok, x, _ = _dca_recovery_ok(sym, t, price, entry, require_pullback=True)
            if not ok: continue
            eq = equity(); bal = exchange.fetch_balance(); free = float((bal.get("free") or {}).get("USDT", 0) or 0)
            if eq <= 0 or free < MIN_ORDER_USDT: continue
            spend = _dca_risk_budget(eq, free, price, entry, qty0, stop)
            if spend < MIN_ORDER_USDT: continue
            with EXEC_LOCK:
                bot_health_now, _, _ = health_scores()
                if bot_health_now < ENTRY_HEALTH_FLOOR: continue
                fresh = next((z for z in get_positions() if z["symbol"] == sym), None)
                if not fresh or int(fresh.get("dca_done") or 0): continue
                live_t = exchange.fetch_ticker(sym) or {}; live_price = float(live_t.get("last") or 0)
                live_entry = float(fresh.get("entry_price") or 0); live_qty = float(fresh.get("quantity") or 0); live_stop = float(fresh.get("stop_loss") or 0)
                if min(live_price, live_entry, live_qty, live_stop) <= 0 or live_price <= live_stop: continue
                if live_stop > live_entry * (1 - DCA_MIN_STOP_PCT / 100.0): continue
                if (live_entry-live_price)/live_entry*100 < DCA_TRIGGER_PCT: continue
                if stop_open(sym, live_qty, live_stop) is not True: continue
                live_ok, live_x, live_why = _dca_recovery_ok(sym, live_t, live_price, live_entry, require_pullback=True)
                if not live_ok: continue
                eq2 = equity(); free2 = float((exchange.fetch_balance().get("free") or {}).get("USDT", 0) or 0)
                if eq2 <= 0: continue
                spend = math.floor(min(spend, _dca_risk_budget(eq2, free2, live_price, live_entry, live_qty, live_stop), bot_reserve_room(free2))*100)/100
                if spend < MIN_TRADE_USDT: continue
                order = place_market_buy(sym, spend, minimum_gross=MIN_TRADE_USDT, automatic_route="auto_dca")
                px, filled, base_fee = fill_info(order, sym, spend/live_price)
                add_qty = max(0.0, float(filled)-float(base_fee or 0))
                if add_qty <= 0: raise RuntimeError("DCA fill quantity could not be verified")
                fee, fee_est = order_fee_usdt(order, sym, px, filled, with_meta=True)
                combined_qty = float(fresh["quantity"])+add_qty
                old_cost = float(fresh["entry_price"])*float(fresh["quantity"])
                combined_avg = (old_cost+float(px)*add_qty)/combined_qty
                portfolio_risk_after_mark = portfolio_downside_risk_usdt()
                current_pos_risk = max(0.0, (live_entry-live_stop)*live_qty)
                other_risk = max(0.0, float(portfolio_risk_after_mark)-current_pos_risk) if portfolio_risk_after_mark is not None else float("inf")
                combined_risk = max(0.0, (combined_avg-live_stop)*combined_qty)
                if portfolio_risk_after_mark is None or combined_risk > eq2*RISK_PER_TRADE_PCT/100.0 + 1e-8 or other_risk+combined_risk > eq2*MAX_PORTFOLIO_DOWNSIDE_RISK_PCT/100.0 + 1e-8:
                    _unwind_dca_addition(sym, add_qty, fresh, px, fee, fee_est, "AUTO DCA")
                    send_alert(f"⛔ AUTO DCA {sym} add-on unwound: actual fill would exceed whole-position downside-risk limits.", layer="alert")
                    continue
                stop_ok = replace_stop_safely(sym, combined_qty, live_stop)
                if stop_ok:
                    add_position(sym, px, add_qty, live_stop, kind=fresh.get("kind") or "manual", entry_fee_usdt=fee, entry_fee_estimated=fee_est)
                    update_position(sym, dca_done=1, last_dca_at=int(time.time()))
                    send_alert(f"🟢 AUTO DCA {sym}: added ${_spent(order, spend):.2f} after {pullback:.2f}% pullback; downtrend alone was not a blocker. Avg {combined_avg:.8g}; full-position stop verified at {live_stop:.8g}. One DCA used for this cycle.", layer="alert")
                else:
                    _unwind_dca_addition(sym, add_qty, fresh, px, fee, fee_est, "AUTO DCA")
        except Exception as e:
            log(f"auto DCA {sym}: {str(e)[:160]}")

# ---------------- AUTOMATIC BUY-BACK AFTER A STOP-LOSS ----------------
REBUY_ENABLED = True  # mandatory stop-loss recovery; pending proceeds are always ring-fenced
REBUY_DROP_PCT = 6.0  # required discount from the actual stop-sale price
REBUY_MIN_BELOW_STOP_PCT = _efloat("REBUY_MIN_BELOW_STOP_PCT", "0.3")   # a buy-back is never above the price the stop sold at; this margin covers the round-trip fees
REBUY_MIN_WAIT_MIN = 0.0  # assess immediately; buyback still requires a safe discount or positive trend
REBUY_WINDOW_HOURS = 72.0  # hard 72-hour expiry, not configurable
REBUY_MAX_PER_DAY = 0  # no daily cap: repeat stop-out/buyback cycles while safety and funds permit
REBUY_VOL_FADE = _efloat("REBUY_VOL_FADE", "0.7")            # exhaustion rule: recent volume at most this share of the earlier peak volume
_REBUY_LOCK = threading.Lock()

def _rebuy_load():
    try: d = json.loads(kv_get("rebuy_pending", "{}") or "{}")
    except Exception: d = {}
    return d if isinstance(d, dict) else {}

def pending_rebuy_usdt(exclude=None):
    """USDT that came from stop-loss sales and is held PENDING for a buy-back of that coin (max REBUY_WINDOW_HOURS).
    It is never available to manual buys, automatic buys or the reserve calculations."""
    try:
        now = time.time(); tot = 0.0
        for sym, r in _rebuy_load().items():
            if exclude and sym == exclude: continue
            if now - float(r.get("t") or 0) >= REBUY_WINDOW_HOURS * 3600: continue
            tot += max(0.0, float(r.get("usdt") or 0))
        return tot
    except Exception: return 0.0

def _rebuy_pending_for(sym):
    r = _rebuy_load().get(sym)
    return max(0.0, float(r["usdt"])) if r and "usdt" in r else None

def _protected_reserve_amount(uncommitted_cash):
    """Persistent protected-cash floor: it cannot shrink merely because other cash was spent."""
    try:
        cash = max(0.0, float(uncommitted_cash))
        stored = max(0.0, float(kv_get("protected_reserve_usdt", "0") or 0))
        target = max(stored, cash * RESERVE_PROTECTED_PCT / 100.0)
        if target > stored + 1e-8:
            kv_set("protected_reserve_usdt", round(target, 8))
        return min(cash, target)
    except Exception:
        # Fail closed: if the reserve floor cannot be read, protect the configured share now.
        return max(0.0, float(uncommitted_cash)) * RESERVE_PROTECTED_PCT / 100.0

def _usable_free(free, manual=False):
    """Spendable USDT after ring-fencing pending buybacks and a persistent protected 20% reserve.

    During coin X's buyback, X's own pending proceeds remain spendable only by that buyback.
    The protected reserve applies only to non-pending cash and never shrinks just because
    ordinary trades consume the remaining balance.
    """
    try:
        cash = max(0.0, float(free))
        own_sym = getattr(_L, "rebuy_sym", None)
        own_pending = _rebuy_pending_for(own_sym) if own_sym else 0.0
        other_pending = pending_rebuy_usdt(exclude=own_sym)
        uncommitted = max(0.0, cash - other_pending - (own_pending or 0.0))
        protected = _protected_reserve_amount(uncommitted)
        # A user-released portion is available only to owner-directed manual orders.
        # Automatic strategy sizing always preserves the full protected floor.
        if manual:
            released = max(0.0, float(kv_get("protected_reserve_released_usdt", "0") or 0))
            protected = max(0.0, protected - min(protected, released))
        return max(0.0, uncommitted - protected + (own_pending or 0.0))
    except Exception:
        return 0.0

def _rebuy_note(sym, sell_px, entry, why, usdt=0.0):
    """Remember a stop-loss exit (at a loss) and hold its proceeds pending so the bot can consider buying the coin back."""
    if not REBUY_ENABLED: return
    try:
        with _REBUY_LOCK:
            d = _rebuy_load(); old = d.get(sym) or {}
            prev = float(old.get("usdt") or 0) if old and time.time() - float(old.get("t") or 0) <= REBUY_WINDOW_HOURS * 3600 else 0.0
            d[sym] = {"t": time.time(), "px": float(sell_px), "entry": float(entry), "why": str(why)[:30], "next": 0, "usdt": round(prev + max(0.0, float(usdt)), 8)}
            kv_set("rebuy_pending", json.dumps(d))
    except Exception as e: log(f"rebuy note {sym}: {str(e)[:80]}")

def _rebuy_structure(sym, x):
    """Returns (no_fresh_low, exhausted, text) from completed 1h candles.
    no_fresh_low: the last two closed hours did not make a lower low than the 10 hours before them (the fall has stopped).
    exhausted: no fresh low + bounced >=1% off the 12h low + volume faded from its earlier peak + RSI back in 35-65."""
    closed = _closed_ohlcv(exchange.fetch_ohlcv(sym, "1h", limit=30) or [], "1h")
    if len(closed) < 14: return False, False, "not enough completed hourly candles"
    recent, prior = closed[-2:], closed[-12:-2]
    no_fresh_low = min(float(c[3]) for c in recent) >= min(float(c[3]) for c in prior)
    low12 = min(float(c[3]) for c in closed[-12:]); price = float(x["price"])
    bounce = (price / low12 - 1) * 100 if low12 > 0 else 0.0
    peak_vol = max(float(c[5] or 0) for c in prior); recent_vol = sum(float(c[5] or 0) for c in recent) / len(recent)
    fade = peak_vol > 0 and recent_vol <= REBUY_VOL_FADE * peak_vol
    rsi = float(x["rsi"]); exhausted = bool(no_fresh_low and bounce >= 1.0 and fade and 35 <= rsi <= 65)
    return bool(no_fresh_low), exhausted, f"bounce {bounce:.1f}% off 12h low · volume {recent_vol / peak_vol * 100 if peak_vol else 0:.0f}% of earlier peak · RSI {rsi:.0f}"

def auto_rebuy_pass():
    """Use each coin's ring-fenced stop proceeds to rebuy at -6% from stop price or on a confirmed upturn.

    Downtrend alone is not a veto. Falling-knife status is. Unused proceeds expire after 72 hours.
    """
    if not REBUY_ENABLED or time.time() - STATE.get("rebuy_at", 0) < 55: return
    STATE["rebuy_at"] = time.time()
    with _REBUY_LOCK: pending = _rebuy_load()
    if not pending: return
    now = time.time()
    expired = [k for k, v in pending.items() if now - float(v.get("t") or 0) >= REBUY_WINDOW_HOURS * 3600]
    if expired:
        with _REBUY_LOCK:
            cur = _rebuy_load()
            for k in expired: cur.pop(k, None)
            kv_set("rebuy_pending", json.dumps(cur))
        for k in expired:
            send_alert(f"⏱ BUY-BACK WINDOW EXPIRED: {k}. ${float(pending[k].get('usdt') or 0):.2f} is released to ordinary available cash; the protected 20% reserve remains inaccessible.", layer="alert")
            pending.pop(k, None)
    if not pending or not trading_allowed(): return
    held = {p["symbol"] for p in get_positions()}; remove = set(); update = {}
    for sym, r in list(pending.items()):
        try:
            age = now - float(r.get("t") or 0)
            if age >= REBUY_WINDOW_HOURS * 3600: remove.add(sym); continue
            if sym in held or age < REBUY_MIN_WAIT_MIN * 60 or now < float(r.get("next") or 0): continue
            if not market_is_active_spot_usdt(sym): continue
            x = entry_timing(sym, exchange.fetch_ticker(sym) or {}, force=True)
            if any(x.get(k) is None for k in ("price", "rsi", "ma5", "ma10", "change24")): continue
            price, sell_px, c24 = float(x["price"]), float(r["px"]), x.get("change24")
            if verdict_flag(x, c24) == "FALLING KNIFE": continue
            no_fresh_low, exhausted, txt = _rebuy_structure(sym, x)
            discount = sell_px > 0 and price <= sell_px * (1 - REBUY_DROP_PCT / 100.0)
            uptrend = price > float(x["ma5"]) and float(x["ma5"]) > float(x["ma10"]) and 40 <= float(x["rsi"]) <= 70
            # Do not reject a coin merely because it is still in a downtrend: the -6% route is allowed
            # whenever the coin is not classified as a falling knife. The alternative route requires
            # a confirmed positive MA/RSI uptrend.
            if not (discount or uptrend):
                continue
            pending_cash = max(0.0, float(r.get("usdt") or 0))
            if pending_cash < MIN_ORDER_USDT: continue
            why = (f"BUYBACK {REBUY_DROP_PCT:g}% below stop-sale price" if discount else "BUYBACK on confirmed positive uptrend") + f" · {txt}"
            _L.rebuy_sym = sym
            try: bought = open_trade(sym, float(c24 or 0), float(x["rsi"]), why, rebuy=True)
            finally: _L.rebuy_sym = None
            if bought:
                remove.add(sym)
                send_alert(f"🔁 BUY-BACK EXECUTED: {sym}. Stop-sale proceeds were reserved for this coin; new holding cycle begins with one fresh DCA opportunity.", layer="alert")
            else:
                r["next"] = now + 300; update[sym] = r
        except Exception as e:
            log(f"auto rebuy {sym}: {str(e)[:120]}")
    if remove or update:
        with _REBUY_LOCK:
            cur = _rebuy_load()
            for sym in remove: cur.pop(sym, None)
            for sym, r in update.items():
                if sym in cur: cur[sym] = r
            kv_set("rebuy_pending", json.dumps(cur))

def _watch_dca_loop():
    time.sleep(15)
    next_tick = time.monotonic()
    while True:
        try: tracked_coins_pass()
        except Exception as e: log(f"tracked coins pass: {str(e)[:120]}")
        try: auto_dca_pass()
        except Exception as e: log(f"automatic DCA pass: {str(e)[:120]}")
        try: auto_rebuy_pass()
        except Exception as e: log(f"auto rebuy pass: {str(e)[:120]}")
        try: auto_rotation_review_pass()
        except Exception as e: log(f"8-hour rotation review: {str(e)[:120]}")
        try: auto_rotation_execute_pass()
        except Exception as e: log(f"rotation execution pass: {str(e)[:120]}")
        next_tick += 60.0
        threading.Event().wait(max(0.0, next_tick - time.monotonic()))

def review_manual_positions():
    """Every 15 minutes assess each held coin for SELL / ROTATE / HOLD; assessment never submits an order."""
    now = time.time()
    if now - STATE.get("manual_ai_review_at", 0) < 900: return
    STATE["manual_ai_review_at"] = now
    positions = get_positions()
    held = {p.get("symbol") for p in positions}
    candidates = [r for r in (STATE.get("momentum") or []) if r.get("sym") not in held and _is_buy_advice(r)]
    candidates.sort(key=lambda r: (float(r.get("score") or 0), -float(r.get("risk") or 100)), reverse=True)
    alternative = candidates[0] if candidates else None
    for pos in positions:
        sym = pos.get("symbol")
        if not sym: continue
        try:
            candles = _closed_ohlcv(exchange.fetch_ohlcv(sym, "15m", limit=6), "15m")
            if len(candles) < 3:
                decision, reason = "WAIT", "Not enough completed 15-minute candles to assess momentum reliably."
            else:
                closes = [float(c[4]) for c in candles]
                last, prev = closes[-1], closes[-2]
                ma3 = sum(closes[-3:]) / 3.0
                uptrend = last > prev and last >= ma3
                verdict_now, _ = verdict(sym)
                if verdict_now in ("SELL", "FALLING KNIFE"):
                    decision = "SELL REVIEW"
                    reason = f"Position verdict is {verdict_now}; review the existing exit/stop rules."
                elif not uptrend and alternative and float(alternative.get("score") or 0) >= 70 and float(alternative.get("risk") or 100) <= 40:
                    decision = "ROTATE REVIEW"
                    reason = (f"No confirmed 15-minute uptrend; stronger screened alternative is "
                              f"{alternative['sym'].split('/')[0]} (score {float(alternative.get('score') or 0):.0f}, "
                              f"risk {float(alternative.get('risk') or 0):.0f}).")
                elif not uptrend:
                    decision = "HOLD / WEAK"
                    reason = "No confirmed 15-minute uptrend and no sufficiently strong alternative passed the current screen."
                else:
                    decision = "HOLD"
                    reason = "15-minute price structure is still rising; no rotation signal."
            key = f"position_15m_review:{sym}"
            previous = kv_get(key, "")
            current = f"{decision}|{reason}"
            if previous != current:
                alt_note = f"\nAlternative: {alternative['sym'].split('/')[0]}" if alternative and decision == "ROTATE REVIEW" else ""
                send_alert(f"🕒 15-MIN POSITION ASSESSMENT: {sym} — {decision}\n{reason}{alt_note}\nAssessment only: no sell/rotation order placed. Exchange stop and configured exit rules remain active.", layer="alert")
            kv_set(key, current)
        except Exception as e:
            log(f"15m position assessment {sym}: {str(e)[:120]}")
        if pos.get("kind") == "manual":
            try:
                ai_decision, ai_reason = manual_ai_comment(sym)
                ai_key = f"manual_ai_last:{sym}"; previous_ai = kv_get(ai_key, "")
                if not previous_ai or previous_ai.split("|", 1)[0] != ai_decision:
                    send_alert(f"🧠 MANUAL POSITION REVIEW: {sym} — {ai_decision}\n{ai_reason}\nAdvisory only; normal stop/TP management remains active.", layer="alert")
                kv_set(ai_key, f"{ai_decision}|{ai_reason}")
            except Exception as e: log(f"manual AI position review {sym}: {str(e)[:100]}")

# ---------------- COMMANDS ----------------
# ---------------- MENUS (MENU / TOOL / SYSTEM / MARKET / SETTING) ----------------
SHORTCUT_CATALOG = {   # key: (button label, command)
    "portfolio": ("💼 Holdings", "/portfolio"), "positions": ("💼 Holdings & Positions", "/portfolio"), "tracked": ("👀 Tracked / Recovery", "/tracked"),
    "markets": ("🌐 Market", "/markets"), "gates": ("🚦 Gates", "/gates"),
    "audit": ("🩺 Audit", "/audit"), "health": ("❤️ Health", "/health"), "history": ("🧾 History", "/history"),
    "chat": ("💬 Ask AI", "/chat"), "system": ("⚙️ System", "/system"),
}
DEFAULT_SHORTCUTS = ["portfolio", "tracked"]
MENU_BUTTON = "📋 Menu"
BUTTONS = {"next": "/next", "prev": "/prev", "📋 menu": "/menu", **{lab.lower(): cmd for lab, cmd in SHORTCUT_CATALOG.values()}, "💬 chat": "/chat"}
_EMOJI_RE = re.compile(r"[\U0001F1E6-\U0001F1FF\U0001F300-\U0001FAFF\u2600-\u27BF\uFE0F\u200D]")
BUTTONS.update({_EMOJI_RE.sub("", k).strip(): v for k, v in list(BUTTONS.items()) if _EMOJI_RE.sub("", k).strip() and _EMOJI_RE.sub("", k).strip() not in ("buy", "sell")})   # Telegram labels are sent without emoji (_phone_safe_telegram), so taps arrive without them

def get_shortcuts():
    try: ks = json.loads(kv_get("shortcuts", "") or "[]")
    except Exception: ks = []
    ks = ["portfolio" if k == "positions" else k for k in ks if k in SHORTCUT_CATALOG]
    ks = list(dict.fromkeys(ks))[:2]
    for k in DEFAULT_SHORTCUTS:
        if len(ks) < 2 and k not in ks: ks.append(k)
    return ks[:2]

def keyboard():
    return {"keyboard": [[MENU_BUTTON] + [SHORTCUT_CATALOG[k][0] for k in get_shortcuts()]], "resize_keyboard": True, "is_persistent": True, "input_field_placeholder": "Type a coin or command"}

# ---- editable settings (saved in the database, applied live, always inside safe limits) ----
CFG = {   # key: (label, global name, step, min, max, type)
    "sl": ("Stop-loss %", "STOP_LOSS_PCT", 0.5, 6.0, 10.0, float), "trail": ("Trailing stop %", "TRAIL_PCT", 0.5, 0.3, 8.0, float),
    "maxtrade": ("Max trade % of equity", "MAX_TRADE_PCT_OF_EQUITY", 1.0, 1.0, 20.0, float),
    "maxpos": ("Max open positions", "MAX_OPEN_POSITIONS", 1, 1, 20, int), "dll": ("Daily loss limit %", "DAILY_LOSS_LIMIT_PCT", 0.5, 0.5, 5.0, float),
    "conf": ("Min AI confidence", "BUY_MIN_CONF", 5, 50, 90, int),
    "mrsi": ("Manual overbought RSI", "MANUAL_OVERBOUGHT_RSI", 1.0, 60.0, 85.0, float),
    "pb": ("Pullback strategy", "STRATEGY_PULLBACK", 0, 0, 1, bool), "mo": ("Momentum strategy", "STRATEGY_MOMENTUM", 0, 0, 1, bool),
    "bo": ("Breakout strategy", "STRATEGY_BREAKOUT", 0, 0, 1, bool), "bn": ("Oversold-bounce strategy", "STRATEGY_BOUNCE", 0, 0, 1, bool),
    "vb": ("Verdict-BUY strategy", "STRATEGY_VERDICT", 0, 0, 1, bool), "council": ("Daily AI strategy vote (2 of 3)", "STRATEGY_COUNCIL", 0, 0, 1, bool),
    "vblock": ("Block SELL / falling knife / overbought", "VERDICT_BLOCK", 0, 0, 1, bool), "vexit": ("Sell auto positions on those verdicts", "VERDICT_EXIT", 0, 0, 1, bool),
    "moauto": ("Momentum auto-buy", "MOMENTUM_AUTO_BUY", 0, 0, 1, bool), "learn": ("AI learns from losses", "LEARN", 0, 0, 1, bool),
    "voice": ("Voice alerts (spoken)", "VOICE_ALERTS", 0, 0, 1, bool), "textal": ("Text alerts (written)", "TEXT_ALERTS", 0, 0, 1, bool),
    "hourly": ("Hourly balance notice", "HOURLY_BALANCE", 0, 0, 1, bool),
    "mpd": ("Momentum buys per day", "MOMENTUM_MAX_PER_DAY", 1, 1, 6, int), "rs": ("Beat BTC by % (4h)", "MOMENTUM_RS_MIN_PCT", 0.5, 0.0, 5.0, float),
    "mscore": ("Momentum min score", "MOMENTUM_MIN_SCORE", 5, 50, 80, int), "min24": ("Min 24h gain %", "MIN_24H", 0.25, 0.5, 3.0, float),
    "rsimin": ("Pullback RSI min", "RSI_MIN", 1.0, 35.0, 55.0, float), "rsimax": ("Pullback RSI max", "RSI_MAX", 1.0, 60.0, 68.0, float),
    "ext": ("Max stretch above MA10 %", "MAX_EXTENSION_PCT", 0.5, 2.0, 5.0, float), "vol": ("Min 24h volume $", "MIN_VOLUME_USDT", 5e5, 5e5, 1e7, float),
    "cool": ("Re-buy cooldown (h)", "REBUY_COOLDOWN_HOURS", 1.0, 1.0, 12.0, float),
    "nn": ("New-token alerts", "NEW_NOTIFY", 0, 0, 1, bool), "nab": ("New-token auto-buy", "NEW_AUTO_BUY", 0, 0, 1, bool),
    "nusd": ("Buy size $", "NEW_BUY_USDT", 1.0, 2.0, 100.0, float), "npd": ("Auto-buys per day", "NEW_MAX_PER_DAY", 1, 1, 10, int),
    "nmax": ("Max open new tokens", "NEW_MAX_OPEN", 1, 1, 6, int), "nsl": ("Stop-loss %", "NEW_STOP_PCT", 1.0, 6.0, 25.0, float),
    "ntr": ("Trailing stop %", "NEW_TRAIL_PCT", 1.0, 2.0, 25.0, float), "nvol": ("Min 24h volume $", "NEW_MIN_VOLUME", 50000.0, 50000.0, 5e6, float),
    "nsp": ("Max spread %", "NEW_MAX_SPREAD_PCT", 0.25, 0.25, 5.0, float), "nwait": ("Wait after listing (min)", "NEW_WAIT_MIN", 1, 0, 60, int),
    "nrun": ("Max run-up since seen %", "NEW_MAX_RUNUP_PCT", 5.0, 5.0, 200.0, float), "nage": ("Stop trying after (h)", "NEW_MAX_AGE_H", 1, 1, 48, int),
}
PROFILES = {   # one-tap trade-frequency presets; risk per trade, stops, position cap and the daily loss lock are NOT changed by them
    "careful":  {"mpd": 1, "rs": 3.0, "mscore": 60, "min24": 1.5,  "rsimin": 45.0, "rsimax": 68.0, "ext": 3.0, "vol": 5e6, "cool": 6.0},
    "balanced": {"mpd": 2, "rs": 2.0, "mscore": 60, "min24": 1.25, "rsimin": 42.0, "rsimax": 68.0, "ext": 3.5, "vol": 4e6, "cool": 4.0},
    "active":   {"mpd": 3, "rs": 1.0, "mscore": 55, "min24": 1.0,  "rsimin": 40.0, "rsimax": 68.0, "ext": 4.0, "vol": 3e6, "cool": 3.0},
}
def current_profile():
    for n, d in PROFILES.items():
        if all(abs(float(_cfg_get(k)) - v) < 1e-9 for k, v in d.items()): return n
    return "custom"
def set_profile(name):
    for k, v in PROFILES[name].items():
        typ = CFG[k][5]; val = typ(v); globals()[CFG[k][1]] = val; kv_set("cfg:" + k, val)
    log(f"profile -> {name}")
CFG_GROUPS = {   # menu item: (title, keys, note)
    "auto": ("🤖 AUTO-TRADING", ["pb", "mo", "moauto", "bo", "bn", "vb", "council", "vblock", "vexit"], "Turn each automatic strategy on or off."),
    "manual": ("🖐 MANUAL TRADING", ["mrsi"], "Manual BUY is automatically sized from the fixed 0.5% account-risk rule; only the overbought safety threshold is adjustable."),
    "risk": ("🛡 RISK MANAGEMENT", ["maxtrade", "maxpos", "dll"], "Risk per trade is fixed at 0.5% of equity. Position size, portfolio downside and exposure caps remain enforced."),
    "sl": ("🛑 STOP-LOSS", ["sl", "trail"], "Applies to NEW positions; open ones keep their stops."),
    "limits": ("📏 POSITION LIMITS", ["maxpos", "maxtrade"], "Trade size is risk-based; portfolio exposure and cash limits still apply."),
    "dll": ("📉 DAILY LOSS LIMIT", ["dll"], "New buys lock for the day when realised + unrealised loss reaches this."),
    "ai": ("🧠 AI CONFIGURATION", ["conf", "learn"], "Buy advice below the confidence is skipped."),
    "notif": ("🔔 NOTIFICATIONS", ["voice", "textal", "hourly", "nn"], ""),
    "newtok": ("🆕 NEW TOKENS", ["nn", "nab", "nusd", "npd", "nmax", "nsl", "ntr", "nvol", "nsp", "nwait", "nrun", "nage"],
               "New listings are auto-buy eligible by default, subject to listing age, liquidity, spread, run-up, stop, risk/reward, wallet and portfolio safety rules."),
    "freq": ("🎚 TRADE FREQUENCY", ["mpd", "rs", "mscore", "min24", "rsimin", "rsimax", "ext", "vol", "cool"], "Looser = more trades but weaker setups. Risk per trade, stops, the position cap and the daily loss lock stay as set."),
}

def _cfg_get(k): return globals()[CFG[k][1]]
def _cfg_fmt(k):
    v = _cfg_get(k)
    if CFG[k][5] is bool: return "ON" if v else "OFF"
    if k == "vol": return f"{float(v) / 1e6:g}M"
    if k == "nvol": return f"{float(v) / 1e3:g}k"
    return f"{v}" if CFG[k][5] is int else f"{float(v):g}"

def apply_settings():
    try:
        if kv_get("mig_v73") != "1":               # one-time: the old 1.5% stop / 2.5% target / 1% trail only if you had never changed them
            for k_, old_, new_ in (("sl", "1.5", "4"), ("tp1", "2.5", "5"), ("trail", "1.0", "2.5")):
                if kv_get("cfg:" + k_) in (None, old_, str(float(old_)), "1"): kv_set("cfg:" + k_, new_)
            kv_set("mig_v73", "1")
    except Exception as _e: _swallow(_e)
    try:
        if kv_get("mig_v82") != "1":               # V84.5: stop at least 6% so the -4% DCA trigger precedes the stop; trailing stop 8%
            kv_set("cfg:sl", "6"); kv_set("cfg:trail", "8")
            kv_set("mig_v82", "1")
    except Exception as _e: _swallow(_e)
    try:
        if kv_get("mig_maxpos20") != "1":          # one-time: raise the saved limit to 20 (you can lower it again in Setting > Position Limits)
            kv_set("cfg:maxpos", "20"); kv_set("mig_maxpos20", "1")
    except Exception as _e: _swallow(_e)
    try:
        if kv_get("mig_newauto_default_v1") != "1":
            if os.getenv("NEW_AUTO_BUY") is None: kv_set("cfg:nab", "1")
            kv_set("mig_newauto_default_v1", "1")
    except Exception as _e: _swallow(_e)
    for k, (lab, name, step, lo, hi, typ) in CFG.items():
        raw = kv_get("cfg:" + k)
        if raw is None: continue
        try:
            v = (raw == "1") if typ is bool else typ(float(raw))
            if typ is not bool and not (lo <= v <= hi): continue
            globals()[name] = v
        except Exception as _e: _swallow(_e)
    # Enforce the stop/DCA ordering even when loading a legacy saved setting.
    if float(STOP_LOSS_PCT) < DCA_MIN_STOP_PCT:
        globals()["STOP_LOSS_PCT"] = DCA_MIN_STOP_PCT
    if float(NEW_STOP_PCT) < DCA_MIN_STOP_PCT:
        globals()["NEW_STOP_PCT"] = DCA_MIN_STOP_PCT
    kv_set("cfg:sl", str(STOP_LOSS_PCT)); kv_set("cfg:nsl", str(NEW_STOP_PCT))
    # AIs are only trade-screeners for user-requested fresh manual buys.
    globals()["STRATEGY_COUNCIL"] = False
    globals()["MOMENTUM_AI_GATE"] = False
    # The owner's required 0.5% account-equity risk per trade is fixed, not a UI override.
    globals()["RISK_PER_TRADE_PCT"] = 0.5
    kv_set("cfg:risk", "0.5")
    # LEARN remains controlled by AI_LEARN / saved setting; it records losing-trade lessons only.

def cfg_change(k, op):
    if k == "council": return  # AI is not used to govern automated strategy selection
    lab, name, step, lo, hi, typ = CFG[k]; cur = globals()[name]
    if typ is bool: new = not cur
    else:
        new = cur + step if op == "+" else cur - step
        new = max(lo, min(hi, round(new, 4)))
        if typ is int: new = int(round(new))
    if k in ("sl", "nsl") and float(new) < DCA_MIN_STOP_PCT: return
    if k == "rsimin" and new > RSI_MAX - 8: return
    if k == "rsimax" and new < RSI_MIN + 8: return
    globals()[name] = new; kv_set("cfg:" + k, ("1" if new else "0") if typ is bool else new)
    log(f"setting {k} -> {new}")

def cfg_screen(group, mid=None):
    title, keys, note = CFG_GROUPS[group]; rows = []; lines = [title, "━━━━━━━━━━"]
    if group == "freq":
        cp = current_profile(); lines.append(f"Profile: {cp.upper()}")
        rows.append([(("✅ " if cp == n else "") + n.capitalize(), f"pr:{n}") for n in PROFILES])
    for k in keys:
        lab = CFG[k][0]; lines.append(f"{lab}: {_cfg_fmt(k)}")
        if CFG[k][5] is bool: rows.append([(f"{'🟢' if _cfg_get(k) else '⚪'} {lab}: {_cfg_fmt(k)}", f"cf:{k}:t:{group}")])
        else: rows.append([("➖", f"cf:{k}:-:{group}"), (f"{lab} {_cfg_fmt(k)}", f"cf:{k}:i:{group}"), ("➕", f"cf:{k}:+:{group}")])
    if note: lines.append("\n" + note)
    rows.append([("🔙 Setting", "m:setting"), ("📋 Menu", "m:menu")])
    show("\n".join(lines), inline(rows), None, mid)

def shortcut_screen(slot=None, mid=None):
    cur = get_shortcuts()
    if slot is None:
        show(f"⌨️ SHORTCUTS\nBottom keyboard: {MENU_BUTTON} + two shortcuts.\nSlot 1: {SHORTCUT_CATALOG[cur[0]][0]}\nSlot 2: {SHORTCUT_CATALOG[cur[1]][0]}",
             inline([[("Change slot 1", "sc:1"), ("Change slot 2", "sc:2")], [("🔙 Setting", "m:setting")]]), None, mid); return
    items = [(SHORTCUT_CATALOG[k][0], f"sc:{slot}:{k}") for k in SHORTCUT_CATALOG if k not in cur or cur[int(slot) - 1] == k]
    rows = [items[i:i + 2] for i in range(0, len(items), 2)] + [[("🔙 Shortcuts", "m:shortcuts")]]
    show(f"⌨️ Pick shortcut for slot {slot}", inline(rows), None, mid)

# ---- screens ----
def _fmt_money(v): return f"{v:+,.2f} USDT"

def positions_text():
    """Compatibility alias: Holdings is the single consolidated portfolio/positions screen."""
    return holdings_text()


def history_text(n=10):
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM trades ORDER BY ts DESC LIMIT ?", (n,))]; c.close()
    if not rows: return "🧾 TRADE HISTORY\nNo closed trades yet."
    head = f"{'When':<11} {'Coin':<6} {'PnL USDT':>8}  Reason"
    body = "\n".join(f"{time.strftime('%d%b %H:%M', time.gmtime(r['ts'] + 3600)):<11} {r['symbol'].split('/')[0][:6]:<6} {r['pnl']:>+7.2f}  {str(r['reason'])[:14]}" for r in rows)
    return "🧾 <b>TRADE HISTORY</b> (last " + str(len(rows)) + ", UTC+1)\n<pre>" + html.escape(head + "\n" + body) + "</pre>"

def pnl_text():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM trades")]; c.close(); now = time.time()
    live = {}
    def _live(name, fn):
        try: live[name] = ("ok", fn())
        except Exception as e: live[name] = ("err", e)
    ths = [threading.Thread(target=_live, args=("d", daily_row), daemon=True), threading.Thread(target=_live, args=("u", unrealised_net_pnl), daemon=True)]
    for t_ in ths: t_.start()
    for t_ in ths: t_.join(max(0.1, 8.0 - (time.time() - now)))          # V84.3: the live exchange figures get at most 8 s; the closed-trade totals never wait for them
    try:
        if live.get("d", ("", None))[0] != "ok": raise RuntimeError(str(live.get("d", ("", "slow exchange"))[1]) or "slow exchange")
        d = live["d"][1]
    except Exception as e:
        log(f"pnl daily row: {str(e)[:100]}"); d = {"pnl": 0.0}
        try: d["pnl"] = sum(r["pnl"] for r in rows if r["ts"] >= now // 86400 * 86400)       # fall back to today's closed trades
        except Exception: pass
    unreal = live["u"][1] if live.get("u", ("", None))[0] == "ok" else None
    if unreal is None: log("pnl unrealised: unavailable or slow")
    def s(days): return sum(r["pnl"] for r in rows if r["ts"] >= now - days * 86400)
    lines = ["💰 PROFIT & LOSS", "━━━━━━━━━━"] + ([_ptag().strip()] if PAPER["on"] else []) + [
             f"Today realised: {_fmt_money(d['pnl'])}" + (f" · open {_fmt_money(unreal)}" if unreal is not None else ""),
             f"Last 7 days: {_fmt_money(s(7))}", f"Last 30 days: {_fmt_money(s(30))}", f"All time: {_fmt_money(sum(r['pnl'] for r in rows))}"]
    if rows:
        wins = [r["pnl"] for r in rows if r["pnl"] > 0]; losses = [r["pnl"] for r in rows if r["pnl"] <= 0]
        fees = sum((r.get("entry_fee_usdt") or 0) + (r.get("exit_fee_usdt") or 0) for r in rows)
        gross_wins = sum(wins)
        gross_losses = abs(sum(losses))
        pf = (gross_wins / gross_losses) if gross_losses > 0 else (float("inf") if gross_wins > 0 else 0.0)
        ordered = sorted(rows, key=lambda r: (r.get("ts") or 0))
        curve = peak = 0.0
        max_dd = 0.0
        for trade in ordered:
            curve += float(trade.get("pnl") or 0)
            peak = max(peak, curve)
            max_dd = max(max_dd, peak - curve)
        pf_text = "∞" if math.isinf(pf) else f"{pf:.2f}"
        lines += [f"Trades {len(rows)} · win rate {len(wins) / len(rows) * 100:.0f}% · profit factor {pf_text}",
                  f"Avg win {_fmt_money(sum(wins) / len(wins)) if wins else '—'} · avg loss {_fmt_money(sum(losses) / len(losses)) if losses else '—'}",
                  f"Best {_fmt_money(max(r['pnl'] for r in rows))} · worst {_fmt_money(min(r['pnl'] for r in rows))}",
                  f"Closed-trade max drawdown: ${max_dd:.2f} (realised PnL sequence, not intratrade equity drawdown)",
                  f"Fees paid: ${fees:.2f}"]
    else: lines.append("No closed trades yet.")
    try: extra = strategy_stats_text()
    except Exception as e: log(f"pnl strategy stats: {str(e)[:100]}"); extra = ""
    return "\n".join(lines) + extra

def dashboard_text():
    eq = equity(); d = daily_row(); bs = STATE.get("buy_served"); hb = time.time() - STATE["hb_engine"]
    try:
        free_usdt = float((exchange.fetch_balance().get("free") or {}).get("USDT", 0) or 0)
        pend_usdt = pending_rebuy_usdt(); free_shown = max(0.0, free_usdt - pend_usdt)
        protected_usdt = _protected_reserve_amount(free_shown)
        spendable_usdt = max(0.0, free_shown - protected_usdt)
        invested = portfolio_exposure_usdt(); risk_now = portfolio_downside_risk_usdt()
        next_budget = risk_position_budget(eq, free_usdt, STOP_LOSS_PCT, INITIAL_ENTRY_RISK_PCT) if eq > 0 else 0.0
        risk_text = f"Downside at stops ${risk_now:.2f}/${eq * MAX_PORTFOLIO_DOWNSIDE_RISK_PCT / 100:.2f}" if risk_now is not None and eq > 0 else "Downside risk unavailable"
        exposure_room = _available_new_exposure(eq) if eq > 0 else 0.0
        capital_text = f"Free ${free_shown:.2f} · Spendable ${spendable_usdt:.2f} · Protected reserve ${protected_usdt:.2f} · Invested ${invested:.2f} · Next trade ≤${next_budget:.2f} · Exposure room ${exposure_room:.2f}" + (f" · Pending buy-back ${pend_usdt:.2f}" if pend_usdt > 0 else "") if invested is not None else f"Free ${free_shown:.2f} · Protected reserve ${protected_usdt:.2f} · Invested valuation unavailable"
    except Exception:
        capital_text = "Capital monitor unavailable"; risk_text = "Downside risk unavailable"
    return "\n".join(["📊 DASHBOARD", "━━━━━━━━━━"] + ([_ptag().strip()] if PAPER["on"] else []) + [
        f"Equity ${eq:.2f}" if eq else "Equity unavailable (see Exchange Connection)",
        capital_text, risk_text,
        f"Trading: {'⏸ PAUSED' if BOT_PAUSED else '🟢 active'}" + (" · 🛑 breaker" if STATE.get("breaker") else ""),
        f"Open {len(get_positions())}/{MAX_OPEN_POSITIONS} · Today realised {_fmt_money(d['pnl'])}",
        f"Risk per coin cycle ≤{RISK_PER_TRADE_PCT:g}% equity (initial {INITIAL_ENTRY_RISK_PCT:g}% + one DCA reserve)",
        f"Tracked recoveries: {sum(1 for z in _watch_status_rows() if z.get('status') == 'RECOVERY')} · Auto DCA {'ON' if AUTO_DCA_ENABLED else 'OFF'} ({DCA_TRIGGER_PCT:g}% / 1 per cycle) · Protected reserve {RESERVE_PROTECTED_PCT:g}%",
        f"BTC filter: {'🔴 BLOCKING' if STATE.get('btc_blocked') else '🟢 ok'}",
        f"Engine {'🟢' if hb < 120 else '🔴'} {int(hb)}s · AI buy advice: {bs[0] if bs else 'not used yet'}",
        f"Strategies: pullback {'ON' if STRATEGY_PULLBACK else 'OFF'} · momentum {'ON' if STRATEGY_MOMENTUM else 'OFF'}"])

def exchange_text():
    L = ["🔌 EXCHANGE CONNECTION", "━━━━━━━━━━"]
    for name, fn in (("Market data (BTC ticker)", lambda: exchange.fetch_ticker("BTC/USDT")), ("Account balance", lambda: exchange.fetch_balance())):
        t0 = time.time()
        try: fn(); L.append(f"🟢 {name}: {int((time.time() - t0) * 1000)} ms")
        except Exception as e: L.append(f"🔴 {name}: {str(e)[:70]}")
    L.append(f"Markets loaded: {len(getattr(exchange, 'markets', {}) or {})} · scan limit {SCAN_RPS:g} req/s · {SCAN_WORKERS} workers")
    return "\n".join(L)

def emergency_text():
    L = ["🚨 EMERGENCY STATUS", "━━━━━━━━━━",
         f"Buying: {'⏸ PAUSED' if BOT_PAUSED else '🟢 enabled'}", f"Circuit breaker: {'🛑 TRIPPED' if STATE.get('breaker') else 'ok'} (errors {len(STATE['errors'])}/{BREAKER_ERRORS})",
         f"Daily loss lock: {'🛑 LOCKED' if kv_get('daily_loss_lock:' + today()) else 'ok'}",
         f"Database: {'🟢 persistent' if DB_PERSISTENT else '🔴 NOT persistent (positions can be lost on restart)'}"]
    for p in get_positions():
        try: ok = bool(stop_open(p["symbol"], p["quantity"], p["stop_loss"]))
        except Exception: ok = None
        L.append(f"Stop {p['symbol'].split('/')[0]}: {'✅ on exchange' if ok else '⚠️ unverified' if ok is None else '🔴 MISSING'}")
    if not get_positions(): L.append("No open positions to protect.")
    try: L.append("Doctor: " + ("⚠️ abnormal, run AI Doctor" if abnormal() else "no abnormal condition"))
    except Exception as _e: _swallow(_e)
    return "\n".join(L)

def activity_text():
    c = conn(); n = c.execute("SELECT COUNT(*) FROM trades WHERE ts>=?", (time.time() - 86400,)).fetchone()[0]; c.close()
    try: mo = int(kv_get(f"momo_count:{today()}", 0) or 0)
    except Exception: mo = 0
    sc = STATE.get("scan") or {}; au = STATE.get("audit") or {}
    return "\n".join(["📋 TRADING ACTIVITY", "━━━━━━━━━━", f"Trades closed in 24h: {n}", f"Momentum buys today: {mo}/{MOMENTUM_MAX_PER_DAY}",
        f"Last pullback scan: {_ago((sc.get('pb') or {}).get('t'))}", f"Last momentum scan: {_ago((sc.get('mo') or {}).get('t'))}",
        f"Last momentum buy check: {_ago((sc.get('mo_buy') or {}).get('t'))}", f"Last audit: {_ago(au.get('t'))}"])

def errors_text():
    e = recent_errors(12, 180)
    return "🧯 ERROR LOG (last 3h)\n" + ("\n".join(e) if e else "No errors logged. ✅")

def scan_history_text():
    return scan_monitor_text() + "\n" + monitor_text()

def _open_orders_all():
    out = []
    for trig in (False, True):
        try:
            for o in exchange.fetch_open_orders(None, params={"trigger": True} if trig else {}): out.append((o, trig))
        except Exception as e: log(f"open orders (trigger={trig}): {str(e)[:80]}")
    return out

def orphan_orders():
    tracked = {p["symbol"] for p in get_positions()}
    return [(o, t) for o, t in _open_orders_all() if o.get("symbol") not in tracked]

def cancel_orders_screen(mid=None):
    orph = orphan_orders(); tracked = len(get_positions())
    if not orph:
        show(f"🧹 CANCEL ORDERS\nNo stray orders. Stops of your {tracked} open position(s) are never touched here.", inline([[("🔙 Tool", "m:tool")]]), None, mid); return
    lines = [f"{o.get('symbol')} {o.get('side')} {o.get('amount')} @ {o.get('price') or o.get('triggerPrice') or '—'}" for o, _ in orph[:10]]
    show("🧹 CANCEL ORDERS\n" + str(len(orph)) + " order(s) not linked to any tracked position:\n" + "\n".join(lines) + "\n\nStops of tracked positions are never touched.",
         inline([[(f"🗑 Cancel these {len(orph)}", "cx:go"), ("🔙 Tool", "m:tool")]]), None, mid)

def cancel_orphans():
    n = 0
    for o, trig in orphan_orders():
        try: exchange.cancel_order(o["id"], o.get("symbol"), {"trigger": True} if trig else {}); n += 1
        except Exception as e: log(f"cancel orphan: {str(e)[:80]}")
    return n

def sell_menu(mid=None):
    if manual_off("selling"): return
    pos = get_positions()
    if not pos:
        show("SELL\nNo open positions to sell. Type /sell COIN when a position is available.", inline([[ ("🏠 Main menu", "m:main") ]]), None, mid); return
    held = ", ".join(p["symbol"].split("/")[0] for p in pos)
    show("SELL\nOpen positions: " + held + "\nUse /sell COIN to choose an amount, /sell COIN 7.5 to sell 7.5 USDT, or /sell COIN all. The existing exchange stop remains protected until a confirmed market fill.", inline([[ ("🏠 Main menu", "m:main") ]]), None, mid)

def sell_confirm(base, mid=None):
    if manual_off("selling"): return
    p = next((x for x in get_positions() if x["symbol"] == f"{base}/USDT"), None)
    if not p: show("💸 SELL\nThat position is no longer open.", inline([[("🔙 Sell", "m:sell")]]), None, mid); return
    try: val = float(p['quantity']) * float(exchange.fetch_ticker(p["symbol"])["last"])
    except Exception: val = None
    amts = sorted({round(val * f) for f in (0.25, 0.5, 0.75)}) if val else []                    # whole-dollar amounts: about a quarter, half and three quarters of the holding
    amts = [a for a in amts if MIN_ORDER_USDT <= a <= val - 1.05]
    rows = [[(f"${a:,.0f}", f"sy:{base}:u{a:g}") for a in amts]] if amts else []
    rows.append([(f"✅ All {base}" + (f" (≈${val:,.2f})" if val else ""), f"sy:{base}:all"), ("✖ Cancel", "m:sell")])
    show(f"💸 SELL {base}\nHolding {float(p['quantity']):.6g}" + (f" ≈ ${val:,.2f}" if val else "") + ". How many USDT to sell at market now?\n"
         f"Any other amount: type /sell {base} 7.5", inline(rows), None, mid)

def sell_do(base, pct=100.0, usdt=None):
    """Sell all or part of a tracked position at market. The part that stays keeps its stop-loss (re-placed for the smaller size)."""
    if manual_off("selling"): return
    p = next((x for x in get_positions() if x["symbol"] == f"{base}/USDT"), None)
    if not p: send_alert("Position is no longer open.", layer="alert"); return
    try:
        sym = p["symbol"]; price = float(exchange.fetch_ticker(sym)["last"]); total = float(p["quantity"])
        frac = (float(usdt) / (total * price)) if usdt else float(pct) / 100.0
        if frac <= 0: send_alert(f"❌ MANUAL SELL {base}: nothing to sell (amount must be above 0).", layer="alert"); return
        frac = min(frac, 1.0); q = total * frac; note = ""
        if frac < 0.999 and (total - q) * price < 1.05:
            q = total; frac = 1.0; note = " (what would remain is under $1, so all of it is sold)"
        if q * price < MIN_ORDER_USDT:
            send_alert(f"❌ MANUAL SELL {base}: ${q * price:.2f} is below Bitget's minimum order (about ${MIN_ORDER_USDT:.2f}). Sell a larger part.", layer="alert"); return
        part = frac < 0.999
        exit_position(p, price, "MANUAL SELL (partial)" if part else "MANUAL SELL", qty=None if not part else q)
        if note: send_alert(f"ℹ️ {base}{note}", layer="alert")
        if part:
            left = next((x for x in get_positions() if x["symbol"] == sym), None)
            if left:
                ensure_stop(left)
                send_alert(f"✂️ PARTIAL SELL {base}: sold {frac * 100:.0f}% · {float(left['quantity']):.6g} left, stop {float(left['stop_loss']):.6g} re-placed.", layer="alert")
    except Exception as e: send_alert(f"❌ MANUAL SELL FAILED {base}: {str(e)[:150]}", layer="alert")

def sell_command(arg):
    """/sell -> menu    /sell SOL -> pick a USDT amount    /sell SOL 7.5 -> sell 7.5 USDT worth    /sell SOL all -> everything"""
    parts = arg.split()
    if not parts: sell_menu(); return
    base = parts[0].upper().replace("/USDT", "")
    if len(parts) == 1: sell_confirm(base); return
    a = parts[1].lower().replace("$", "").replace(",", "")
    try:
        if a.endswith("%"): sell_do(base, pct=float(a[:-1]))
        elif a in ("all", "max"): sell_do(base, pct=100)
        else: sell_do(base, usdt=float(a))
    except ValueError: send_alert("Usage: /sell COIN 7.5 (USDT amount)  or  /sell COIN all", layer="alert")

def buy_menu(mid=None):
    held = {p["symbol"] for p in get_positions()}
    cands = [r["sym"].split("/")[0] for r in (STATE.get("momentum") or []) if _is_buy_advice(r) and r["sym"] not in held][:5]
    names = ", ".join(cands) if cands else "No coin has buy advice right now."
    show("MANUAL BUY\nCurrent screened candidates: " + names + "\nType /buy COIN for automatic risk-based sizing, or /buy COIN AMOUNT for a maximum spend. No Buy action buttons are shown; normal market, account and risk checks remain active.", inline([[ ("🏠 Main menu", "m:main") ]]), None, mid)

def query_menu(mid=None):
    rows = [[("🪙 Coin All", "q:all"), ("🧭 Verdict", "q:verdict")],
            [("🟢 Verdict Buy", "q:buy"), ("🔬 Individual Coin Analysis", "q:coin")],
            [("🏠 Main menu", "m:main")]]
    show("🧭 QUERY\nChoose one of the four market views.", inline(rows), None, mid)


def coin_picker(mid=None):
    held = [p["symbol"].split("/")[0] for p in get_positions()]
    cands = [r["sym"].split("/")[0] for r in (STATE.get("momentum") or [])][:9]
    bases = list(dict.fromkeys(held + cands))[:12]
    rows = [[(b, f"qi:{b}") for b in bases[i:i + 3]] for i in range(0, len(bases), 3)]
    rows += [[("🔙 Query", "q:menu"), ("🏠 Main menu", "m:main")]]
    STATE["await_query_coin"] = time.time()
    show("🔬 INDIVIDUAL COIN ANALYSIS\nTap a listed coin or type any Bitget spot coin name (e.g. SOL) within 3 minutes.", inline(rows), None, mid)

def _grid(items, per=2): return [items[i:i + per] for i in range(0, len(items), per)]
MENUS = {
    # Core screens stay short; low-frequency diagnostics live under Advanced.
    "menu": ("📋 DASHBOARD", [("📊 Dashboard", "a:dash"), ("💼 Holdings & Positions", "pf:r"), ("👀 Tracked / Recovery", "a:tracked"), ("🧾 Trade History", "a:hist"), ("🤖 Ask AI", "a:ask")]),
    "tool": ("🛠 TOOLS", [("🩺 Audit", "sys:audit"), ("🔬 Coin Analysis", "a:coin"), ("🪙 Convert Dust to BGB", "a:dust"), ("🧹 Cancel Stray Orders", "a:cancel")]),
    "system": ("🖥 SYSTEM", [("📟 Bot Status", "sys:panel"), ("🔌 Exchange Connection", "a:exch"), ("🚨 Emergency Status", "a:emerg"), ("📋 Trading Activity", "a:act"), ("🧯 Error Logs", "a:err"), ("⏸ Pause trading", "sys:pause"), ("🛑 Emergency Break", "sys:break")]),
    "market": ("🌐 MARKET", [("🔍 Search Coin", "a:search"), ("🧭 Ask Market", "a:qhelp"), ("🆕 New Listings", "a:newl")]),
    "setting": ("⚙️ SETTINGS", [("🤖 Auto-Trading", "cg:auto"), ("🖐 Manual Trading", "cg:manual"), ("🛡 Risk Management", "cg:risk"), ("🛑 Stop-Loss", "cg:sl"), ("📏 Position Limits", "cg:limits"), ("📉 Daily Loss Limit", "cg:dll"), ("🎚 Trade Frequency", "cg:freq"), ("🧠 AI Configuration", "cg:ai"), ("🔔 Notifications", "cg:notif"), ("🆕 New Tokens", "cg:newtok"), ("📝 Paper Mode", "m:paper")]),
    "advanced": ("➕ ADVANCED & MAINTENANCE", [("🔭 Scanner Configuration", "a:scancfg"), ("🧹 Data Reset", "dr:ask"), ("⌨️ Keyboard Shortcuts", "m:shortcuts"), ("📡 Scan History", "a:scanh"), ("🗂 Coin Database", "a:coins"), ("💾 Backup", "sys:backup"), ("🛠 AI Repair", "sys:fixai"), ("🩺 AI Doctor", "sys:doctor")]),
}

def _menu_items(name):
    """Build context-aware menus without deleting or disabling underlying features."""
    items = list(MENUS[name][1])
    if name == "menu":
        n = len(get_positions())
        items = [(f"💼 Holdings & Positions ({n})" if cb == "pf:r" else label, cb) for label, cb in items]
    elif name == "tool":
        n = len(get_positions())
        items = [(label, cb) for label, cb in items if not (cb == "m:sell" and n == 0)]
        try:
            if not orphan_orders(): items = [(label, cb) for label, cb in items if cb != "a:cancel"]
        except Exception:
            pass  # retain inspection access if the exchange cannot be queried
    elif name == "system":
        items = [(label, cb) for label, cb in items if cb not in ("sys:pause", "sys:resume")]
        if not BOT_PAUSED:
            items.insert(5, ("⏸ Pause trading", "sys:pause"))
    elif name == "market":
        if not NEW_NOTIFY and not NEW_AUTO_BUY:
            items = [(label, cb) for label, cb in items if cb != "a:newl"]
    elif name == "setting" and get_positions():
        items = [(label, cb) for label, cb in items if cb != "m:paper"]
    return items

def normal_menu_text():
    # Keep the capital monitor visible on the Normal landing screen.
    try: cap = "\n".join(dashboard_text().splitlines()[2:5])
    except Exception: cap = "Capital monitor unavailable"
    return ("⚡ NORMAL MODE\n"
            f"Trading {'PAUSED' if BOT_PAUSED else 'ACTIVE'} · {len(get_positions())} open position(s)\n"
            + cap + "\nExisting short-term trading controls and workflows are unchanged.")
def normal_menu_kb():
    return inline([[ ("📋 Dashboard", "m:menu"), ("🛠 Trade", "m:tool")],
                   [("🌐 Market", "m:market"), ("🖥 System", "m:system")],
                   [("⚙️ Settings", "m:setting")]])
def menu_text():
    return ("🤖 BOTSNIPER — SELECT MODE\n"
            "━━━━━━━━━━━━━━━━\n"
            "Choose the trading environment. Normal and Long Term keep separate strategies, capital and positions.")
def menu_kb():
    return inline([[("⚡ Normal", "mode:normal"), ("🌱 Long Term", "mode:longterm")]])

def show_menu(name, mid=None):
    if name == "main": show(menu_text(), menu_kb(), None, mid); return
    title, _ = MENUS[name]
    items = _menu_items(name)
    rows = _grid(items)
    if name == "setting": rows.append([("➕ Advanced", "m:advanced")])
    rows.append([("🏠 Main menu", "m:main")])
    show(title + "\n" + ("No actions currently need attention." if not items else "Choose an action."), inline(rows), None, mid)

def _fail_bucket(f):
    f = str(f)
    for key, name in (("not in the bot", "not in coin database"), ("API can't trade", "API can't trade (Bitget refused)"), ("24H Change", "24h change out of range"), ("volume", "volume too low"), ("spread", "spread too wide"), ("bid/ask", "no bid/ask"), ("cooling", "cooling down"),
                      ("RSI", "RSI out of range"), ("stretched", "stretched above MA10"), ("trend", "trend (price>MA5>MA10)"), ("spike", "15m vertical spike"), ("candle", "no candle data"), ("15m data", "no candle data"), ("gate error", "gate error")):
        if key in f: return name
    return f[:24]

def funnel_text():
    L = ["🔬 TRADE FUNNEL", "━━━━━━━━━━", f"Profile: {current_profile().upper()} · open {len(get_positions())}/{MAX_OPEN_POSITIONS}"]
    block = []
    if BOT_PAUSED: block.append("buying is PAUSED")
    if STATE.get("breaker"): block.append("circuit breaker tripped")
    if kv_get("daily_loss_lock:" + today()): block.append("daily loss lock")
    if len(get_positions()) >= MAX_OPEN_POSITIONS: block.append("max positions reached")
    if STATE.get("btc_blocked") and STRATEGY_PULLBACK: block.append("BTC filter (pullback only)")
    L.append("Blocking buys now: " + (", ".join(block) if block else "nothing ✅"))
    ut = untradable_map()
    if ut: L.append("API can't trade: " + ", ".join(k.split("/")[0] for k in sorted(ut)) + f" (retried after {UNTRADABLE_DAYS} days)")
    rows = STATE.get("gate_rows") or []
    if rows:
        cnt = {}
        for r in rows:
            if not r[3]: cnt[_fail_bucket((r[4] or ["?"])[0])] = cnt.get(_fail_bucket((r[4] or ["?"])[0]), 0) + 1
        npass = sum(1 for r in rows if r[3])
        L += ["", f"PULLBACK: {len(rows)} scanned → {npass} passed gates"] + [f"  {n:>4}  {k}" for k, n in sorted(cnt.items(), key=lambda x: -x[1])[:6]]
    else: L += ["", "PULLBACK: no scan finished yet"]
    m = STATE.get("monitor")
    if m and m.get("rows") is not None:
        cnt = {}
        for r in m["rows"]:
            if not _is_buy_advice(r): k = str(r.get("why") or "wait").split(" ")[0][:14]; cnt[k] = cnt.get(k, 0) + 1
        adv = sum(1 for r in (STATE.get("momentum") or []) if _is_buy_advice(r))
        try: mo = int(kv_get(f"momo_count:{today()}", 0) or 0)
        except Exception: mo = 0
        L += ["", f"MOMENTUM: {m.get('scored', 0)} scored → {adv} buy advice · bought today {mo}/{MOMENTUM_MAX_PER_DAY}"] + [f"  {n:>4}  held back: {k}" for k, n in sorted(cnt.items(), key=lambda x: -x[1])[:4]]
        note = ((STATE.get("scan") or {}).get("mo_buy") or {}).get("status")
        if note: L.append(f"  last buy check: {note[:60]}")
    fa = STATE.get("funnel_ai") or {}
    if fa.get("day") == today():
        L += ["", f"AI TODAY: pullback BUY {fa.get('pb_buy', 0)} / SKIP {fa.get('pb_skip', 0)} · momentum BUY {fa.get('mo_buy', 0)} / SKIP {fa.get('mo_skip', 0)}"]
        for k, v in (fa.get("why") or {}).items(): L.append(f"  last {k} skip: {v}")
    L += ["", "Too few trades? Setting ▸ Trade Frequency (Careful / Balanced / Active)."]
    return "\n".join(L)

def strategy_stats_text():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM trades")]; c.close()
    if not rows: return ""
    L = ["", "BY STRATEGY (net of fees)"]; warn = []
    for kind in ("pullback", "momentum", "breakout", "bounce", "verdict", "ai", "manual"):
        rs = [r for r in rows if (r.get("kind") or "pullback") == kind]
        if not rs: continue
        w = sum(1 for r in rs if r["pnl"] > 0); tot = sum(r["pnl"] for r in rs); exp = tot / len(rs)
        L.append(f"  {kind:<8} {len(rs):>3} trades · win {w / len(rs) * 100:.0f}% · avg {_fmt_money(exp)} · total {_fmt_money(tot)}")
        if len(rs) >= 15 and exp < 0: warn.append(f"⚠️ {kind} loses money on average after {len(rs)} trades; consider switching it off or tightening it.")
    ex = {}
    for r in rows:
        k = str(r["reason"]).split(" ")[0]; ex.setdefault(k, []).append(r["pnl"])
    L.append("EXITS: " + " · ".join(f"{k} {len(v)} ({sum(v):+.2f})" for k, v in sorted(ex.items(), key=lambda x: -len(x[1]))[:4]))
    return "\n".join(L + warn)

def search_label(x):
    """EARLY / NEUTRAL / LATE / OVERBOUGHT. Overbought uses the same 1h-RSI line that blocks manual buys."""
    if x.get("rsi") is not None and x["rsi"] >= MANUAL_OVERBOUGHT_RSI: return "OVERBOUGHT", "🔥", f"1h RSI {x['rsi']:.0f} is at/above {MANUAL_OVERBOUGHT_RSI:.0f}; manual buys are blocked"
    if x["label"] == "EARLY": return "EARLY ENTRY", "🟢", "uptrend building, not stretched"
    if x["label"] == "LATE": return "LATE ENTRY", "🔴", x.get("reason") or "already stretched"
    return "NEUTRAL", "🟡", x.get("reason") or "wait for confirmation"

def _find_base(q):
    q = re.sub(r"[^A-Z0-9]", "", str(q).upper().replace("/USDT", "").replace("USDT", "")) or ""
    if not q: return None, []
    if is_stock_token(q): return None, []                       # tokenized stocks / ETFs are not handled at all
    if f"{q}/USDT" in exchange.markets and exchange.markets[f"{q}/USDT"].get("active", True): return q, []
    near = sorted({m.split("/")[0] for m in exchange.markets if m.endswith("/USDT") and ":" not in m and q in m.split("/")[0] and not is_stock_token(m.split("/")[0])}, key=lambda b: (not b.startswith(q), len(b)))[:6]
    return None, near

# ---------------- TYPE-A-QUESTION MARKET QUERIES ----------------
# Type "looking good", "early entry", "late entry", "overbought", "oversold", "neutral", "volume".
QUERY_HELP = ("🧭 QUERY\n"
              "1. Coin All — all catalogued Bitget spot USDT coins, sorted by 24H change.\n"
              "2. Verdict — six-stage verdicts, strongest BUY first.\n"
              "3. Verdict Buy — coins that have passed all six stages, including 30-minute Paper Mode.\n"
              "4. Individual Coin Analysis — Price, RSI, MA5 and MA10.\n"
              "Market cap is fetched separately from CoinGecko and displayed in compact USD units when a verified match is available; unavailable values are shown as N/A.")
_Q_LABEL = {"coin_all": "Coin All", "verdict": "Verdict", "verdict_buy": "Verdict Buy", "individual": "Individual Coin Analysis",
            "help": "Query help", "good": "Tokens looking good", "early": "Early entries",
            "late": "Late entries", "neutral": "Neutral tokens", "overbought": "Overbought tokens", "oversold": "Oversold tokens",
            "volume": "Most traded", "filter": "RSI and volume filter"}

def market_intent(text):
    t = re.sub(r"[^a-z0-9 ]", " ", str(text).lower()).strip()
    if not t: return None
    if t in ("help", "query", "queries", "commands"): return "help", None
    if t in ("coin all", "all coins", "coins all"): return "coin_all", None
    if t in ("verdict buy", "buy verdict", "buy list"): return "verdict_buy", None
    if t in ("verdict", "verdicts", "all verdicts", "signals", "signal"): return "verdict", None
    if t in ("individual", "individual coin", "coin analysis", "individual coin analysis"): return "individual", None
    w=t.split()
    if len(w)==1 and (is_stock_token(w[0]) or f"{w[0].upper()}/USDT" in exchange.markets): return None
    return None

def top_token_set():
    """Bases in the bot's coin database, or None when it cannot be read right now (then nothing is blocked on that ground)."""
    try:
        u = token_universe()
        return {r[0] for r in u} if u else None
    except Exception: return None

# ---------------- COIN DATABASE (the bot's own catalog of the Bitget spot market) ----------------
# Every CATALOG_SECONDS the bot reads ALL Bitget spot USDT coins, sorts each into "ok" (a real, tradable token) or "excluded" (with the reason: stablecoin, leveraged token,
# tokenized stock/ETF, Bitget refuses it, no price, low volume) and saves it in its own table. Every scanner, buy list and typed query reads this catalog,
# so the bot's list is never the same as Bitget's raw list, and its numbers are always known (Coin Database screen, /coins).
CATALOG_SECONDS = max(20, _eint("CATALOG_SECONDS", "60"))
_CAT = {"t": 0.0, "rows": [], "stat": {}, "raw": []}
_CAT_LOCK = threading.Lock()

def market_is_active_spot_usdt(sym):
    """Fail closed unless Bitget explicitly confirms an active spot USDT market."""
    try:
        if not isinstance(sym, str) or sym.count("/") != 1 or ":" in sym:
            return False
        base, quote = sym.split("/", 1)
        if not base or quote != "USDT" or base in STABLES or base in EXCLUDE_COINS or is_stock_token(base):
            return False
        market = exchange.markets.get(sym)
        if not isinstance(market, dict):
            return False
        return (market.get("symbol") == sym and market.get("active") is True
                and market.get("spot") is True and market.get("quote") == "USDT"
                and market.get("type") in (None, "spot"))
    except Exception:
        return False

def catalog_classify(sym, x, refused):
    base = sym.split('/')[0]
    if not market_is_active_spot_usdt(sym): return "inactive / unavailable market"
    if base in STABLES: return "stablecoin"
    if re.search(r'\d+[LS]$', base): return "leveraged token"
    if is_stock_token(base): return "tokenized stock / ETF"
    if sym in refused: return "Bitget refuses it (Classic account)"
    if not x.get('last') or x.get('percentage') is None: return "no price"
    if (x.get('quoteVolume') or 0) < TOKEN_MIN_VOL: return "low volume"
    return ""

_DORMANT_HIST_CACHE = {}
def dormant_revival_watch(limit=12):
    """Find quiet 14-day tokens now reviving; use stored snapshots and exchange daily candles. Advisory only."""
    now = int(time.time()); cutoff = now - 14 * 86400; found = {}
    # First use durable hourly snapshots (available across restarts/deployments).
    try:
        c = conn(True)
        try:
            bases = [r[0] for r in c.execute("SELECT DISTINCT base FROM coin_history WHERE bucket >= ?", (cutoff,)).fetchall()]
            for base in bases:
                hist = c.execute("SELECT price,vol FROM coin_history WHERE base=? AND bucket>=? ORDER BY bucket", (base, cutoff)).fetchall()
                if len(hist) < 10: continue
                prices = [float(r[0]) for r in hist if r[0] and float(r[0]) > 0]
                vols = [float(r[1] or 0) for r in hist]
                if len(prices) < 10: continue
                quiet_range = (max(prices) / min(prices) - 1) * 100 if min(prices) > 0 else 999
                median_vol = sorted(vols)[len(vols)//2] if vols else 0
                latest = c.execute("SELECT price,pct,vol FROM coin_history WHERE base=? ORDER BY bucket DESC LIMIT 1", (base,)).fetchone()
                if not latest: continue
                price, pct, vol = float(latest[0] or 0), float(latest[1] or 0), float(latest[2] or 0)
                if quiet_range <= 15 and pct >= 8 and vol >= MIN_VOLUME_USDT and (median_vol <= 0 or vol >= median_vol * 1.5):
                    found[base] = (base, pct, vol, price, quiet_range)
        finally: c.close()
    except Exception as e: log(f"dormant snapshot history: {str(e)[:100]}")
    # Use Bitget's actual daily candles too, so older token history is useful immediately after deployment.
    current = sorted((r for r in (_CAT.get("rows") or []) if r[1] is not None and float(r[1]) >= 8 and float(r[2] or 0) >= MIN_VOLUME_USDT), key=lambda r: -float(r[2] or 0))[:40]
    def daily_check(r):
        base, pct, vol, price = r; cached = _DORMANT_HIST_CACHE.get(base)
        if cached and now - cached[0] < 1800: return cached[1]
        result = None
        try:
            candles = _closed_ohlcv(exchange.fetch_ohlcv(f"{base}/USDT", "1d", limit=18), "1d")
            prior = candles[-15:-1] if len(candles) >= 15 else []
            highs = [float(k[2]) for k in prior if k[2] and float(k[2]) > 0]
            lows = [float(k[3]) for k in prior if k[3] and float(k[3]) > 0]
            if len(highs) >= 10 and len(lows) >= 10 and min(lows) > 0:
                quiet_range = (max(highs) / min(lows) - 1) * 100
                if quiet_range <= 15:
                    result = (base, float(pct), float(vol), float(price), quiet_range)
        except Exception as e: log(f"dormant daily history {base}: {str(e)[:80]}")
        _DORMANT_HIST_CACHE[base] = (now, result)
        return result
    try:
        with CtxPool(max_workers=min(8, max(1, len(current)))) as ex:
            for item in ex.map(daily_check, current):
                if item: found[item[0]] = item
    except Exception as e: log(f"dormant daily scan: {str(e)[:100]}")
    return sorted(found.values(), key=lambda r: (r[2], r[1]), reverse=True)[:limit]

def catalog_refresh():
    """Read every Bitget spot USDT coin, classify it, save the catalog. Returns the 'ok' rows (base, 24H %, volume, price) by volume."""
    with _CAT_LOCK:
        tk = exchange.fetch_tickers(); refused = untradable_map(); now = int(time.time())
        ok, rec, raw, reasons = [], [], [], {}
        for sym, x in tk.items():
            if not sym.endswith('/USDT') or ':' in sym: continue
            base = sym.split('/')[0]; why = catalog_classify(sym, x, refused)
            pct = x.get('percentage'); vol = x.get('quoteVolume') or 0; px = x.get('last')
            raw.append((base, pct, vol, why))
            rec.append((base, "excluded" if why else "ok", why, px, pct, vol, now, now))
            if why: reasons[why] = reasons.get(why, 0) + 1
            else: ok.append((base, pct, vol, px))
        ok.sort(key=lambda r: -r[2])
        if TOP_TOKENS > 0: ok = ok[:TOP_TOKENS]
        total = len(raw)
        if total >= 20:                                           # never overwrite the catalog with a broken / empty answer
            c = conn(True)
            try:
                if c.execute("SELECT COUNT(*) FROM coins").fetchone()[0] == 0: rec = [r[:6] + (0, r[7]) for r in rec]      # first fill: arrival time unknown, so nothing counts as "new"
                c.executemany("INSERT INTO coins (base,status,reason,price,pct,vol,first_seen,last_seen) VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(base) DO UPDATE SET "
                              "status=excluded.status, reason=excluded.reason, price=excluded.price, pct=excluded.pct, vol=excluded.vol, last_seen=excluded.last_seen", rec)
                # Keep a durable hourly history for dormant-token/revival detection across restarts and deployments.
                bucket = now // 3600 * 3600
                c.executemany("INSERT OR IGNORE INTO coin_history (base,bucket,price,pct,vol) VALUES (?,?,?,?,?)",
                              [(r[0], bucket, float(r[3]), float(r[4] or 0), float(r[5] or 0))
                               for r in rec if not r[2] and r[3] is not None and float(r[3]) > 0 and float(r[5] or 0) >= VOLUME_MONITOR_USDT])
                c.execute("DELETE FROM coin_history WHERE bucket < ?", (now - 365 * 86400,))
                c.execute("UPDATE coins SET status='gone', reason='no longer listed' WHERE last_seen < ?", (now - 1800,))
                n_db, n_gone, n_new = (c.execute("SELECT COUNT(*) FROM coins").fetchone()[0], c.execute("SELECT COUNT(*) FROM coins WHERE status='gone'").fetchone()[0],
                                       c.execute("SELECT COUNT(*) FROM coins WHERE first_seen > ?", (now - 86400,)).fetchone()[0])
                c.commit()
            finally: c.close()
            _CAT.update(t=time.time(), rows=ok, raw=raw, stat={"bitget": total, "ok": len(ok), "reasons": reasons, "db": n_db, "gone": n_gone, "new24": n_new, "at": now})
        return ok

def token_universe(force=False):
    """The bot's own catalog rows: (base, 24H %, volume, price) of every Bitget spot USDT token that is a real, tradable token. Refreshed in the background."""
    if _CAT["rows"] and not force and time.time() - _CAT["t"] < CATALOG_SECONDS * 2: return _CAT["rows"]
    if force and _CAT["rows"] and time.time() - _CAT["t"] < 15: return _CAT["rows"]
    rows = catalog_refresh()
    return rows if rows else _CAT["rows"]

def _catalog_loop():
    time.sleep(5)
    while True:
        try: catalog_refresh()
        except Exception as e: log(f"coin database refresh failed: {str(e)[:100]}")
        threading.Event().wait(CATALOG_SECONDS)

_WHY_SHORT = {"stablecoin": "stable", "leveraged token": "leveraged", "tokenized stock / ETF": "stock", "Bitget refuses it (Classic account)": "refused", "no price": "no price", "low volume": "low vol"}

def coins_text():
    if not _CAT["stat"]:
        try: token_universe(True)
        except Exception as e: return f"🗂 COIN DATABASE\nNot ready yet ({str(e)[:80]})"
    st = _CAT["stat"]
    if not st: return "🗂 COIN DATABASE\nNo data yet. Try again in a minute."
    L = [f"🗂 COIN DATABASE · bot v{BOT_VERSION}", "━━━━━━━━━━", f"Bitget spot (USDT pairs): {st['bitget']}", f"Bot database, usable: {st['ok']}", f"Excluded by the bot: {st['bitget'] - st['ok']}"]
    for k, v in sorted(st["reasons"].items(), key=lambda kv: -kv[1]): L.append(f"  • {k}: {v}")
    L.append(f"Tracked in database (all time): {st['db']} · delisted: {st['gone']} · new in 24h: {st['new24']}")
    try: _n = len(_us_live()); L.append("US stock-ticker list: " + (f"{_n} symbols, loaded {int((time.time() - _US_LIVE['t']) / 3600)}h ago" if _n else "NOT LOADED (stock detection is using the short built-in list only)"))
    except Exception as _e: _swallow(_e)
    try:
        _sus = sorted(r[0] for r in _CAT["rows"] if r[0][:1] == "R" and r[0] not in _REAL_R_COINS)
        if _sus: L.append(f"R-coins still allowed ({len(_sus)}): " + ", ".join(_sus[:20]) + "\nAny of these a stock? Send /why COIN, or /block COIN")
    except Exception as _e: _swallow(_e)
    try:
        _rn = sorted(b for b in _CUR["nochain"] if b.startswith("R") and b not in _REAL_R_COINS)
        L.append("Coin network list: " + (f"loaded {int((time.time() - _CUR['t']) / 3600)}h ago · {len(_CUR['nochain'])} coins without a chain · {len(_rn)} of them R-coins treated as stocks" if _CUR["t"] else "NOT LOADED yet"))
    except Exception as _e: _swallow(_e)
    try:
        _a = sorted(_kv_set_of("stock_auto"))
        L.append(f"Stocks found by the bot itself (flat on weekends): {len(_a)}" + (" · " + ", ".join(_a[:12]) if _a else "") + f" · checked {sum(1 for v in _FLAT.values() if v)} flagged of {len(_FLAT)}")
    except Exception as _e: _swallow(_e)
    L.append(f"Updated every {CATALOG_SECONDS}s · last {int(time.time() - _CAT['t'])}s ago")
    L.append(price_technical_reset_status())
    # Prospective manual-buy watch: monitor the full -60% to +3% 24H range; never an auto-buy signal.
    manual_watch = sorted((r for r in _CAT["rows"] if r[1] is not None and float(r[2] or 0) >= VOLUME_MONITOR_USDT and -60.0 <= float(r[1]) <= 3.0), key=lambda r: float(r[2] or 0), reverse=True)
    L.append(f"\n👀 MANUAL BUY WATCH · 24H -60% to +3% · {len(manual_watch)} coins")
    L.append(f"Prospective manual candidates only; volume watch starts at ${VOLUME_MONITOR_USDT:,.0f}; no automatic purchase from this list.")
    if manual_watch:
        L.extend(f"{r[0]} {float(r[1]):+.1f}% · vol ${float(r[2] or 0)/1e6:.2f}M · ${_px(r[3])}" for r in manual_watch[:15])
    else: L.append("No qualifying coins in the current database refresh.")
    revivals = dormant_revival_watch(8)
    L.append(f"\n📈 DORMANT-TOKEN REVIVALS · {len(revivals)} detected (14-day stored or Bitget daily-candle history)")
    if revivals:
        L.extend(f"{b} {pct:+.1f}% · vol ${vol/1e6:.2f}M · 14d range {rng:.1f}% · ${_px(px)}" for b,pct,vol,px,rng in revivals)
    else: L.append("No confirmed dormant-token revival yet; stored hourly and Bitget daily history are checked.")
    raw = [r for r in _CAT["raw"] if r[1] is not None and r[2] >= TOKEN_MIN_VOL]
    in_bot = {r[0] for r in _CAT["rows"]}
    stk = sorted(r[0] for r in _CAT["raw"] if r[3] == "tokenized stock / ETF" and r[2] >= TOKEN_MIN_VOL)
    stk = sorted(r[0] for r in _CAT["raw"] if r[3] == "tokenized stock / ETF" and r[2] >= TOKEN_MIN_VOL)
    if stk: L.append(f"\nStock tokens skipped ({len(stk)}): " + ", ".join(stk[:40]) + (" …" if len(stk) > 40 else "") + "\nWrongly skipped a real coin? Send /allow COIN")
    return "\n".join(L)

_MA_LAST = {}
def _chain_ok(base, chain):
    x = (_MA_LAST.get(base) or (0, {}))[1]
    val = lambda k: x.get("price") if k == "price" else x.get(k)
    for a, b, op in chain:
        va, vb = val(a), val(b)
        if va is None or vb is None or not (va > vb if op == ">" else va < vb): return False
    return True

def _timed(rows, limit=28, budget=45):
    """Entry timing (1h structure, RSI, MAs) for up to `limit` coins, fetched 8 at a time; stops after `budget` seconds. Results are reused for 5 minutes."""
    sel = rows[:limit]; end = time.time() + budget
    def one(r):
        c = _MA_LAST.get(r[0])
        if c and time.time() - c[0] < 300: x = c[1]
        elif time.time() > end: return None
        else:
            try: x = entry_timing(f"{r[0]}/USDT", {"last": r[3], "percentage": r[1]})
            except Exception: x = {"label": "NEUTRAL", "rsi": None, "extension": None}
            if x.get("rsi") is not None: _MA_LAST[r[0]] = (time.time(), x)
        return (r[0], r[3], r[1], x.get("rsi"), x.get("extension"), x.get("label", "NEUTRAL"), r[2])
    if not sel: return []
    with CtxPool(max_workers=min(8, len(sel))) as ex: return [x for x in ex.map(one, sel) if x]

def market_filter(f, mid=None):
    back = inline([[("🧭 Help", "a:qhelp"), ("🌐 Market", "m:market"), ("💼 Holdings", "pf:r")]])
    try:
        vmin = f.get("vol") or MIN_VOLUME_USDT; rmax, up = f.get("rsi"), f.get("up")
        uni = token_universe(True); rows = [r for r in uni if r[2] >= vmin]
        chain = f.get("chain") or []
        pool = sorted(rows, key=lambda r: r[2], reverse=True)
        tm = _timed(pool, QUERY_SCAN)
        out = [x for x in tm if x[3] is not None and (rmax is None or (x[3] >= rmax if up else x[3] <= rmax)) and _chain_ok(x[0], chain)]
        out = sorted(out, key=lambda x: x[3], reverse=up)[:12] if rmax is not None else sorted(out, key=lambda x: -x[6])[:12]
        nm = lambda k: "Price" if k == "price" else k.upper()
        cond = (" ".join([nm(chain[0][0])] + [f"{o} {nm(b)}" for a, b, o in chain]) + " · ") if chain else ""
        cond += (f"RSI {'above' if up else 'under'} {rmax:g}" if rmax is not None else "any RSI") + f" · 24H volume over {vmin:,.0f} USDT"
        if not out: show(f"🧭 FILTER\n{cond}\nNothing matches right now ({len(tm)} of the top {len(uni)} tokens checked).", back, None, mid); return
        held = {p["symbol"].split("/")[0] for p in get_positions()}; icon = {"EARLY": "🟢", "NEUTRAL": "🟡", "LATE": "🔴"}
        body = "\n".join(f"{('★' if b in held else ' ')}{b[:7]:<7} {_px(p):>9} {c:>+6.1f}% {r:>3.0f} {v/1e6:>6.1f}M {icon.get(lab, '')}" for b, p, c, r, e, lab, v in out)
        head = f"{' Coin':<8} {'Price':>9} {'24H':>7} {'RSI':>3} {'Volume':>7}"
        show(f"🧭 <b>FILTER</b> · {len(out)} found\n{cond}\n<pre>{html.escape(head + chr(10) + body)}</pre>\n🟢 early  🟡 neutral  🔴 late  ★ you hold it\nChecked {len(tm)} of the top {len(uni)} Bitget tokens (stocks/ETFs excluded). Type a coin for its full check.", back, "HTML", mid)
    except Exception as e: show(f"🧭 filter: ❌ {str(e)[:120]}", back, None, mid)

VERDICT_MIN_VOLX = _efloat("VERDICT_MIN_VOLX", "1.0")
_TF4 = {}
def tf4_data(sym):
    """4-hour picture of a coin: price, MA5, MA10 and RSI on 4H candles (cached 5 min). None when it cannot be read."""
    c = _TF4.get(sym)
    if c and time.time() - c[0] < 300: return c[1]
    try:
        cl = [float(k[4]) for k in exchange.fetch_ohlcv(sym, '4h', limit=30) if k and k[4] is not None]
        d = {"p4": cl[-1], "m5_4": sum(cl[-5:]) / 5, "m10_4": sum(cl[-10:]) / 10, "rsi4": rsi_wilder(cl)} if len(cl) >= 15 else None
    except Exception: d = None
    _TF4[sym] = (time.time(), d); return d

def buy_confirm(x):
    """STRICT BUY test, all must hold: 1H (price > MA5 > MA10 > MA20, RSI 48-62, not stretched), volume at least average, and 4H agrees (price > MA5 > MA10, RSI 45-68).
    Returns (ok, why). x["tf4"] is filled in for display."""
    if x.get("label") != "EARLY": return False, "1H not an early uptrend"
    vx = x.get("volx")
    if vx is None or round(vx, 2) < VERDICT_MIN_VOLX: return False, f"volume too thin (x{vx:.1f} of normal)" if vx is not None else "no volume data"
    t4 = tf4_data(x.get("sym") or "") if x.get("sym") else None
    if t4: x["tf4"] = t4
    if not t4: return False, "4H chart not available"
    r4 = t4.get("rsi4")
    if r4 is None or not (45 <= r4 <= 68): return False, f"4H RSI {r4:.0f} outside 45-68" if r4 is not None else "4H RSI unknown"
    if not (t4["p4"] > t4["m5_4"] > t4["m10_4"]): return False, "4H trend not up (price > MA5 > MA10 needed)"
    return True, f"1H and 4H both up, RSI {x.get('rsi', 0):.0f}/{r4:.0f}, volume x{vx:.1f}"

# SIX-STAGE QUALIFICATION BUILD 2026-12-10
# ---------------- SIX-STAGE QUALIFICATION + PER-COIN PAPER GATE ----------------
# Candidate simulation is separate from the account-wide PAPER switch: it uses live public
# prices but never submits exchange orders. A BUY verdict exists only after all six stages.
QUAL_PAPER_MINUTES = max(30, _eint("QUAL_PAPER_MINUTES", "30"))
QUAL_MIN_VOLUME_USDT = max(500000.0, _efloat("QUAL_MIN_VOLUME_USDT", "500000"))
QUAL_MIN_RR = max(1.5, _efloat("QUAL_MIN_RR", "1.5"))
QUAL_FEE_RATE = max(0.0, _efloat("QUAL_FEE_RATE", str(_fee_rate("BTC/USDT"))))
QUAL_SLIPPAGE_PCT = max(0.0, _efloat("QUAL_SLIPPAGE_PCT", str(PAPER_SLIPPAGE_PCT)))
QUAL_POLL_SECONDS = 60
QUAL_LOCK = threading.RLock()
_QUAL_STAGE_CACHE = {}


def _qual_load():
    try:
        d = json.loads(kv_get("qualification_candidates", "{}") or "{}")
        return d if isinstance(d, dict) else {}
    except Exception: return {}


def _qual_save(d):
    kv_set("qualification_candidates", json.dumps(d, separators=(",", ":")))


def _qual_queue_load():
    try:
        q = json.loads(kv_get("qualification_buy_queue", "[]") or "[]")
        return q if isinstance(q, list) else []
    except Exception: return []


def _qual_queue_save(q):
    kv_set("qualification_buy_queue", json.dumps(q[-100:], separators=(",", ":")))


def _normal_regime_profile():
    """Return conservative Normal-mode thresholds for the latest broad-market regime."""
    info = STATE.get("market_regime") or {}
    if not info.get("t") or time.time() - float(info.get("t") or 0) > 300:
        try: info = update_market_regime()
        except Exception as e:
            log(f"Normal market-regime refresh failed: {str(e)[:80]}")
            return None, None
    name = str(info.get("name") or "UNCERTAIN").upper()
    profiles = {
        "TRENDING_BULLISH": {"rsi": (48.0, 68.0), "min_1h": -0.15, "min_4h": -0.30, "min_24h": -1.0},
        "RANGING": {"rsi": (48.0, 62.0), "min_1h": 0.00, "min_4h": -0.15, "min_24h": -2.0},
        "BEARISH": {"rsi": (45.0, 58.0), "min_1h": 0.15, "min_4h": 0.00, "min_24h": -4.0},
    }
    return name, profiles.get(name)


def qualification_stages(sym, force=False):
    """Return five pre-paper stage results and risk levels; fail closed on missing market data."""
    cached=_QUAL_STAGE_CACHE.get(sym)
    if not force and cached and time.time()-cached[0]<45: return dict(cached[1])
    out = {"passed": False, "data_ready": False, "stages": [], "reason": "market data unavailable"}
    try:
        t = exchange.fetch_ticker(sym) or {}
        price = float(t.get("last") or 0); change24 = float(t.get("percentage") or 0)
        volume24 = float(t.get("quoteVolume") or 0)
        o1 = _closed_ohlcv(exchange.fetch_ohlcv(sym, "1h", limit=60) or [], "1h")
        o4 = _closed_ohlcv(exchange.fetch_ohlcv(sym, "4h", limit=40) or [], "4h")
        od = _closed_ohlcv(exchange.fetch_ohlcv(sym, "1d", limit=5) or [], "1d")
        c1 = [float(z[4]) for z in o1 if z and z[4] is not None]
        c4 = [float(z[4]) for z in o4 if z and z[4] is not None]
        cd = [float(z[4]) for z in od if z and z[4] is not None]
        stages=[]
        regime_name, profile = _normal_regime_profile()
        ch1_now = (c1[-1]/c1[-2]-1)*100 if len(c1)>=2 and c1[-2]>0 else -999
        ch4_now = (c4[-1]/c4[-2]-1)*100 if len(c4)>=2 and c4[-2]>0 else -999
        # 1. Primary direction is 1H, confirmed by 4H; thresholds adapt to the broad regime.
        # Uncertain/high-volatility regimes fail closed rather than manufacturing a BUY.
        s1 = bool(profile and price > 0 and len(c1)>=2 and len(c4)>=2 and len(cd)>=2 and
                  ch1_now >= profile["min_1h"] and ch4_now >= profile["min_4h"] and
                  change24 >= profile["min_24h"])
        stages.append((1, s1, f"{regime_name} market · 1H {ch1_now:+.2f}% / 4H {ch4_now:+.2f}% / 24H {change24:+.2f}%"))
        # 2. Trend alignment: price > MA5 > MA10 on both 1H and 4H.
        m5=sum(c1[-5:])/5 if len(c1)>=10 else 0; m10=sum(c1[-10:])/10 if len(c1)>=10 else 0
        m5_4=sum(c4[-5:])/5 if len(c4)>=10 else 0; m10_4=sum(c4[-10:])/10 if len(c4)>=10 else 0
        s2=bool(len(c1)>=10 and len(c4)>=10 and price>m5>m10 and c4[-1]>m5_4>m10_4)
        stages.append((2,s2,"1H and 4H trend alignment"))
        # 3. Liquidity: $500k 24H quote volume and current 1H volume at/above recent baseline.
        vols=[float(z[5] or 0) for z in o1 if z and len(z)>5]
        volx=(vols[-1]/(sum(vols[-13:-1])/12)) if len(vols)>=13 and sum(vols[-13:-1])>0 else 0
        s3=bool(volume24>=QUAL_MIN_VOLUME_USDT and volx>=1.0)
        stages.append((3,s3,f"24H volume ${volume24:,.0f}; 1H volume x{volx:.2f}"))
        # 4. Entry structure: risk/reward plus completed 15m entry confirmation.
        atr=_atr(o1,14) if len(o1)>=25 else None
        support=min(float(z[3]) for z in o1[-20:]) if len(o1)>=20 else 0
        stop=min(price-1.5*atr, support-0.25*atr) if atr and atr>0 and support>0 else 0
        stop_pct=(price-stop)/price*100 if price>0 and stop>0 else 0
        cost_pct=(2*QUAL_FEE_RATE*100)+(2*QUAL_SLIPPAGE_PCT)
        resistance=max((float(z[2]) for z in o1[-20:] if z and len(z)>2 and z[2] is not None),default=0) if len(o1)>=20 else 0
        reward_pct=((resistance/price)-1)*100-cost_pct if price>0 and resistance>0 else 0
        risk_pct=stop_pct+cost_pct
        rr=reward_pct/max(risk_pct,1e-9) if risk_pct>0 else 0
        # 15m is used for entry timing only; it does not replace the 1H/4H trend checks.
        o15 = _closed_ohlcv(exchange.fetch_ohlcv(sym, "15m", limit=8) or [], "15m")
        c15 = [float(z[4]) for z in o15 if z and len(z)>4 and z[4] is not None]
        ma3_15 = sum(c15[-3:])/3 if len(c15)>=3 else 0
        move15 = (c15[-1]/c15[-2]-1)*100 if len(c15)>=2 and c15[-2]>0 else 999
        timing15 = bool(len(c15)>=4 and c15[-1]>c15[-2] and c15[-1]>=ma3_15 and move15<=GATE_MAX_15M_PCT)
        s4=bool(0.6<=stop_pct<=8.0 and rr>=QUAL_MIN_RR and timing15)
        stages.append((4,s4,f"stop {stop_pct:.2f}% · reward/risk {rr:.2f}:1 · 15m {'confirmed' if timing15 else 'not confirmed'} (minimum RR {QUAL_MIN_RR:.1f}:1)"))
        # 5. Momentum: regime-adaptive 1H RSI band; unknown regimes fail closed.
        rsi=rsi_wilder(c1) if len(c1)>=15 else None
        rsi_min, rsi_max = profile["rsi"] if profile else (100.0, 100.0)
        s5=bool(rsi is not None and rsi_min<=rsi<=rsi_max)
        stages.append((5,s5,f"1H RSI {rsi:.1f} (regime band {rsi_min:.0f}-{rsi_max:.0f})" if rsi is not None else "1H RSI unavailable"))
        ch1=ch1_now
        ch4=ch4_now
        chd=(cd[-1]/cd[-2]-1)*100 if len(cd)>=2 and cd[-2]>0 else 0
        strong=bool(all(x[1] for x in stages) and change24>=0.2 and ch1>=0.2 and ch4>=0.2 and chd>=0.2
                    and volume24>=QUAL_MIN_VOLUME_USDT*1.2 and volx>=1.2 and rr>=QUAL_MIN_RR*1.2
                    and rsi is not None and 55<=rsi<=65)
        data_ready=bool(price>0 and len(c1)>=25 and len(c4)>=10 and len(cd)>=2 and len(c15)>=4 and t.get("percentage") is not None and t.get("quoteVolume") is not None)
        out.update(passed=all(x[1] for x in stages), data_ready=data_ready, stages=stages, price=price, ma5=m5, ma10=m10, stop=stop,
                   stop_pct=stop_pct, target=resistance if resistance>price else 0, rr=rr, strong=strong,
                   rsi=rsi, volume=volume24, volx=volx, change24=change24,
                   reason="; ".join(f"Stage {i}: {'PASS' if ok else 'FAIL'} ({why})" for i,ok,why in stages))
    except Exception as e:
        out["reason"] = f"qualification data error: {str(e)[:100]}"
    _QUAL_STAGE_CACHE[sym]=(time.time(),dict(out))
    return out


def qualification_gate(sym, source="auto"):
    """Start/recheck a coin's six-stage cycle. True only after the 30-minute paper test passes."""
    sym=str(sym).upper().replace("-", "/")
    with QUAL_LOCK:
        data=_qual_load(); old=data.get(sym) or {}
        if old.get("status")=="BUY":
            current=qualification_stages(sym)
            if current.get("passed"):
                old.update(checked=time.time(),reason="Six stages passed; current pre-paper gates remain valid")
                data[sym]=old; _qual_save(data)
                return True, "BUY: six stages passed; current gates revalidated"
            _qualification_fail(sym,old,"BUY verdict revoked: "+current.get("reason","pre-paper gate failed"))
            data[sym]=old; _qual_save(data)
            return False,old.get("reason","BUY verdict revoked")
        if old.get("status")=="PAPER" and time.time()-float(old.get("started",0))<QUAL_PAPER_MINUTES*60:
            return False, f"Stage 6 Paper Mode running ({max(0,int((QUAL_PAPER_MINUTES*60-(time.time()-old['started']))/60))} min remaining)"
        pre=qualification_stages(sym)
        if not pre.get("passed"):
            data[sym]={"status":"RESTART","checked":time.time(),"source":source,"reason":pre.get("reason","stage failure"),"failures":int(old.get("failures",0))+1}
            _qual_save(data)
            return False, pre.get("reason","Stages 1–5 not passed")
        # Begin a fresh simulated position; entry fees and slippage are included in the outcome.
        entry=float(pre["price"])*(1+QUAL_SLIPPAGE_PCT/100)
        data[sym]={"status":"PAPER","started":time.time(),"entry":entry,"last":float(pre["price"]),
                   "stop":float(pre["stop"]),"target":float(pre["target"]),"best":entry,"worst":entry,
                   "source":source,"reason":pre["reason"],"stages":pre["stages"],"strong":bool(pre.get("strong")),"rr":float(pre.get("rr") or 0),"failures":int(old.get("failures",0))}
        _qual_save(data)
        return False, f"Stages 1–5 passed; 30-minute Paper Mode started at {entry:.8g}."


def _qualification_fail(sym, row, reason):
    row.update(status="RESTART", checked=time.time(), reason=reason,
               failures=int(row.get("failures",0))+1)
    row.pop("started",None); row.pop("entry",None); row.pop("stop",None); row.pop("target",None)


def _qualification_review_14d():
    """Read-only 14-day performance review; it reports results and never changes trading rules."""
    now=time.time(); last=float(kv_get("qualification_14d_review_at",0) or 0)
    if last and now-last<14*86400: return
    c=conn(); rows=[dict(r) for r in c.execute("SELECT ts,pnl FROM trades WHERE ts>=? ORDER BY ts",(int(now-14*86400),))]; c.close()
    if not rows: kv_set("qualification_14d_review_at",now); return
    pnl=sum(float(r.get("pnl") or 0) for r in rows); wins=sum(1 for r in rows if float(r.get("pnl") or 0)>0)
    peak=0.0; curve=0.0; dd=0.0
    for r in rows:
        curve+=float(r.get("pnl") or 0); peak=max(peak,curve); dd=max(dd,peak-curve)
    send_alert(f"📈 14-DAY PERFORMANCE REVIEW\nTrades: {len(rows)} · wins: {wins} ({wins/len(rows)*100:.1f}%)\nNet realised PnL: ${pnl:+.2f} · max realised drawdown: ${dd:.2f}\nReview only: no automatic strategy changes or trading lock were applied.",layer="alert")
    kv_set("qualification_14d_review_at",now)


def qualification_tick():
    """Monitor each virtual candidate every engine cycle; only a successful test receives BUY."""
    with QUAL_LOCK:
        data=_qual_load(); now=time.time(); changed=False
        for sym,row in list(data.items()):
            if row.get("status")!="PAPER": continue
            try:
                current=qualification_stages(sym)
                if not current.get("passed"):
                    _qualification_fail(sym,row,"Stage 1–5 condition failed during Paper Mode; full cycle restarted: "+current.get("reason",""))
                    changed=True; continue
                t=exchange.fetch_ticker(sym) or {}; px=float(t.get("last") or 0)
                if px<=0: continue
                lows=[]
                try: lows=[float(c[3]) for c in (exchange.fetch_ohlcv(sym,"1m",limit=3) or []) if c and len(c)>3 and c[3] is not None]
                except Exception as _e: _swallow(_e)
                observed_low=min([px]+lows)
                row["last"]=px; row["best"]=max(float(row.get("best",px)),px); row["worst"]=min(float(row.get("worst",px)),observed_low)
                if observed_low<=float(row.get("stop") or 0):
                    _qualification_fail(sym,row,"Paper stop touched on live price/1-minute low; full six-stage cycle restarted")
                elif now-float(row.get("started",now))>=QUAL_PAPER_MINUTES*60:
                    entry=float(row.get("entry") or 0); exit_px=px*(1-QUAL_SLIPPAGE_PCT/100)
                    net_pct=((exit_px/entry)-1)*100-(2*QUAL_FEE_RATE*100) if entry>0 else -999
                    if net_pct>0 and float(row.get("worst",px))>float(row.get("stop") or 0):
                        row.update(status="BUY",checked=now,net_pct=net_pct,reason=f"All six stages passed; 30-minute paper net {net_pct:+.3f}% after estimated fees/slippage")
                        q=_qual_queue_load()
                        source=row.get("source","auto")
                        queue_kind="auto" if source in ("pullback","momentum") else "manual-pending"
                        if not any(x.get("symbol")==sym and x.get("kind") in ("auto","manual-pending","manual") for x in q):
                            q.append({"symbol":sym,"kind":queue_kind,"source":source,"marked":False,"created":now,"strength":net_pct}); _qual_queue_save(q)
                        send_alert(f"🟢 BUY VERDICT: {sym}\nAll six stages passed, including {QUAL_PAPER_MINUTES}-minute Paper Mode. Net simulated return {net_pct:+.3f}% after estimated fees/slippage. Eligible for execution after live safety and wallet checks.",layer="alert")
                    else:
                        _qualification_fail(sym,row,f"Paper test failed: net return {net_pct:+.3f}% after estimated fees/slippage; full cycle restarted")
                changed=True
            except Exception as e: log(f"qualification tick {sym}: {str(e)[:100]}")
        if changed: _qual_save(data)
    _qualification_review_14d()


def _qualification_loop():
    time.sleep(15)
    while True:
        try:
            qualification_tick()
            process_qualification_queue()
        except Exception as e: log(f"qualification loop: {str(e)[:120]}")
        time.sleep(QUAL_POLL_SECONDS)


def qualification_buy_queue_text():
    q=_qual_queue_load(); return "\n".join(f"{x.get('symbol')} · {'MARKED' if x.get('marked') else 'AUTO'} · queued" for x in q) or "No BUY candidates are queued."


def mark_qualified_buy(sym):
    sym=str(sym).upper().replace("-", "/")
    ready,why=qualification_gate(sym,"manual-mark")
    if not ready: return False,"BUY verdict is no longer valid: "+why
    data=_qual_load(); row=data.get(sym) or {}
    if row.get("status")!="BUY": return False,"Only a coin with a current BUY verdict (all six stages passed) can be marked."
    q=_qual_queue_load(); item=next((x for x in q if x.get("symbol")==sym),None)
    if item: item["marked"]=True; item["kind"]="manual"; item["created"]=time.time()
    else: q.append({"symbol":sym,"kind":"manual","marked":True,"created":time.time(),"strength":float(row.get("net_pct") or 0)})
    _qual_queue_save(q)
    return True,f"{sym} marked and queued. The bot will recheck its BUY verdict, wallet, fees and risk limits before buying."


def process_qualification_queue():
    """Execute only current BUY verdicts. Unfunded items remain queued for a later balance check."""
    q=_qual_queue_load()
    if not q or not trading_allowed(): return
    q.sort(key=lambda x:(bool(x.get("marked")),float(x.get("strength") or 0),float(x.get("created") or 0)),reverse=True)
    keep=[]
    for item in q:
        sym=item.get("symbol",""); row=(_qual_load().get(sym) or {})
        if row.get("status")!="BUY": continue
        try:
            if any(p.get("symbol")==sym for p in get_positions()): continue
            if item.get("kind")=="manual-pending": keep.append(item); continue
            ready,_=qualification_gate(sym,"queue")
            if not ready: continue
            bal=exchange.fetch_balance() or {}; free=float((bal.get("free") or {}).get("USDT",0) or 0)
            if free<MIN_ORDER_USDT: keep.append(item); continue
            if item.get("kind")=="manual":
                _L.qualified_buy=True
                try: execute_manual_buy(sym,None)
                finally: _L.qualified_buy=False
            elif item.get("source")=="momentum":
                # Momentum scanner owns this execution route and its ATR/RS sizing.
                keep.append(item)
            elif item.get("source")=="pullback" and (not STRATEGY_PULLBACK or not plan_allows("pullback")):
                keep.append(item)
            else:
                t=exchange.fetch_ticker(sym) or {}; x=entry_timing(sym,t,force=True)
                if x.get("rsi") is None: keep.append(item); continue
                if not open_trade(sym,float(t.get("percentage") or 0),float(x["rsi"]),"Six-stage qualification and 30-minute Paper Mode passed"):
                    keep.append(item)
        except Exception as e:
            log(f"qualification queue {sym}: {str(e)[:100]}"); keep.append(item)
    _qual_queue_save(keep)

def coin_verdict(x, change24):
    """Six-stage verdict: Stage 1–3 failure STRONG SELL; Stage 4–5 failure SELL; Stage 6 pending WATCH; all pass BUY."""
    rsi,p,m5,m10=(x.get("rsi"),x.get("price"),x.get("ma5"),x.get("ma10"))
    if rsi is None or p is None or m5 is None or m10 is None: return None,"not enough 1H data"
    sym=x.get("sym")
    if not sym: return "WATCH","waiting for a symbol-specific six-stage check"
    pre=qualification_stages(sym)
    stages=pre.get("stages") or []
    if not stages or not pre.get("data_ready"): return "WATCH",pre.get("reason","qualification data unavailable")
    early_fail=[z for z in stages if z[0] in (1,2,3) and not z[1]]
    late_fail=[z for z in stages if z[0] in (4,5) and not z[1]]
    if early_fail: return "STRONG SELL","Stage 1–3 failed: "+"; ".join(z[2] for z in early_fail)
    if late_fail: return "SELL","Stage 4–5 failed: "+"; ".join(z[2] for z in late_fail)
    ready,why=qualification_gate(sym,"verdict")
    if not ready: return "WATCH",why
    row=(_qual_load().get(sym) or {})
    return ("STRONG BUY" if row.get("strong") else "BUY"),row.get("reason",why)

def coin_term(base):
    """('LONG'|'SHORT', reason) from the daily chart: LONG only when price > daily MA20 > daily MA50 and daily RSI is not overheated."""
    try:
        cl = [float(c[4]) for c in exchange.fetch_ohlcv(f"{base}/USDT", '1d', limit=60) if c and c[4] is not None]
        if len(cl) < 50: return "SHORT", f"only {len(cl)} days of history"
        m20 = sum(cl[-20:]) / 20; m50 = sum(cl[-50:]) / 50; r = rsi_wilder(cl)
        if cl[-1] > m20 > m50 and (r is None or r < 72): return "LONG", "daily uptrend (price > MA20 > MA50)"
        if cl[-1] > m20 > m50: return "SHORT", "daily uptrend but overheated"
        return "SHORT", "no daily uptrend"
    except Exception: return "SHORT", "daily chart unavailable"

def ext_labels(x, c, need4=False):
    """Every label a coin earns right now: {label: reason}. BUY/SELL/HOLD/WATCH come from coin_verdict; the others:
    FALLING KNIFE = the bot's own buy block (24H -8% or worse and price under 1H MA5); BULLISH = 1H price > MA5 > MA10 with RSI 50-74;
    STRONG BULLISH = BULLISH + price over MA20, RSI 55-70, normal volume, and 4H also up (price > MA5 > MA10, RSI 50-70);
    STRONG BUY = verdict BUY + STRONG BULLISH; STRONG SELL = 1H and 4H both falling (price < MA5 < MA10) with 1H RSI under 40."""
    out = {}; d, why = coin_verdict(x, c)
    if d: out[d] = why
    if d == "STRONG BUY": out["BUY"] = why
    if d == "STRONG SELL": out["SELL"] = why
    rsi, p, m5, m10, m20 = (x.get(k) for k in ("rsi", "price", "ma5", "ma10", "ma20"))
    if None in (rsi, p, m5, m10): return out
    if verdict_flag(x, c) == "FALLING KNIFE": out["FALLING KNIFE"] = f"24H {c:+.1f}% and price under MA5: the bot blocks buying"
    t4 = x.get("tf4")
    if p > m5 > m10 and 50 <= rsi < 75:
        out["BULLISH"] = f"1H price > MA5 > MA10, RSI {rsi:.0f}"
        if need4 and not t4 and x.get("sym"): t4 = tf4_data(x["sym"])
        vx = x.get("volx")
        if (t4 and m20 is not None and p > m20 and 55 <= rsi <= 70 and vx is not None and vx >= VERDICT_MIN_VOLX
                and t4["p4"] > t4["m5_4"] > t4["m10_4"] and t4.get("rsi4") is not None and 50 <= t4["rsi4"] <= 70):
            out["STRONG BULLISH"] = f"1H and 4H both up, price over MA20, RSI {rsi:.0f}/{t4['rsi4']:.0f}, volume x{vx:.1f}"
            if d == "BUY": out["STRONG BUY"] = why
    if p < m5 < m10 and rsi < 40:
        if need4 and not t4 and x.get("sym"): t4 = tf4_data(x["sym"])
        if t4 and t4["p4"] < t4["m5_4"] < t4["m10_4"]: out["STRONG SELL"] = f"1H and 4H both falling, RSI {rsi:.0f}/{(t4.get('rsi4') or 0):.0f}"
    return out

# CoinGecko market-cap data is supplemental to Bitget's working catalog; it never changes trading decisions.
_CG_MCAP = {"at": 0.0, "rows": {}}
_CG_MCAP_TTL = 21600
_CG_IDS = {}
_CG_TECH_CACHE = {}

def _market_cap_map(rows):
    """Fetch a cached CoinGecko market-cap snapshot and match exact symbols with a price sanity check."""
    now = time.time()
    if now - _CG_MCAP["at"] < _CG_MCAP_TTL and _CG_MCAP["rows"]:
        data = _CG_MCAP["rows"]
    elif not cg_ready():
        data = _CG_MCAP["rows"]
    else:
        data = {}
        try:
            with _CG_DATA_LOCK:
                for page in range(1, 5):
                    r = requests.get("https://api.coingecko.com/api/v3/coins/markets",
                                     params={"vs_currency": "usd", "order": "market_cap_desc",
                                             "per_page": 250, "page": page, "sparkline": "false"}, timeout=12)
                    if r.status_code == 429:
                        cg_hit(r)
                        raise RuntimeError("CoinGecko rate limit")
                    r.raise_for_status()
                    batch = r.json() or []
                    for item in batch:
                        symbol = str(item.get("symbol") or "").upper()
                        cap = float(item.get("market_cap") or 0)
                        cg_price = float(item.get("current_price") or 0)
                        if symbol and cap > 0:
                            data.setdefault(symbol, []).append((cap, cg_price))
                            coin_id = str(item.get("id") or "")
                            if coin_id:
                                _CG_IDS.setdefault(symbol, []).append((coin_id, cg_price))
                    if len(batch) < 250: break
            _CG_MCAP.update(at=now, rows=data)
        except Exception as e:
            log(f"CoinGecko market-cap lookup: {str(e)[:90]}")
            data = _CG_MCAP["rows"]
    result = {}
    for base, change, volume, price in rows:
        choices = data.get(str(base).upper(), [])
        valid = [(cap, cp) for cap, cp in choices
                 if price and cp and 0.5 <= cp / float(price) <= 2.0]
        if valid:
            result[base] = max(valid, key=lambda z: z[0])[0]
        elif len(choices) == 1 and not price:
            result[base] = choices[0][0]
    return result

def _coingecko_technical_metrics(sym, timeframe="1h"):
    """RSI/MA5/MA10 from CoinGecko prices only; no Bitget or third-party exchange candles."""
    empty = {"rsi": None, "ma5": None, "ma10": None, "source": "CoinGecko unavailable",
             "timestamp": None, "timeframe": timeframe}
    try:
        base = str(sym).split("/")[0].upper()
        choices = _CG_IDS.get(base) or []
        if not choices:
            _market_cap_map([(base, 0, 0, float((exchange.fetch_ticker(sym) or {}).get("last") or 0))])
            choices = _CG_IDS.get(base) or []
        if not choices or not cg_ready(): return empty
        ticker = exchange.fetch_ticker(sym) or {}
        live_price = float(ticker.get("last") or 0)
        valid = [(cid, cp) for cid, cp in choices if cp and live_price and 0.5 <= cp / live_price <= 2.0]
        if not valid: return empty
        coin_id = min(valid, key=lambda z: abs((z[1] / live_price) - 1))[0]
        ck = (coin_id, timeframe)
        cached = _CG_TECH_CACHE.get(ck)
        if cached and time.time() - cached[0] < 1800: return cached[1]
        with _CG_DATA_LOCK:
            resp = requests.get(f"https://api.coingecko.com/api/v3/coins/{coin_id}/market_chart",
                                params={"vs_currency": "usd", "days": "7", "interval": "hourly"}, timeout=12)
        if resp.status_code == 429:
            cg_hit(resp)
            return empty
        resp.raise_for_status()
        points = resp.json().get("prices") or []
        closes = [float(p[1]) for p in points if isinstance(p, (list, tuple)) and len(p) > 1 and float(p[1]) > 0]
        if timeframe == "4h": closes = closes[::4]
        if len(closes) < 21: return empty
        stamp = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(float(points[-1][0]) / 1000)) if points else None
        result = {"rsi": rsi_wilder(closes), "ma5": sum(closes[-5:]) / 5,
                  "ma10": sum(closes[-10:]) / 10, "source": "CoinGecko market_chart",
                  "timestamp": stamp, "timeframe": timeframe}
        _CG_TECH_CACHE[ck] = (time.time(), result)
        return result
    except Exception as e:
        log(f"CoinGecko technicals {sym} {timeframe}: {str(e)[:90]}")
        return empty


def _query_rsi_map(bases, limit=40):
    """Bound CoinGecko calls per list screen; unqueried or unavailable values remain N/A."""
    selected = list(dict.fromkeys(str(b).upper() for b in bases))[:max(0, int(limit))]
    def one(base):
        data = holdings_technical_metrics(f"{base}/USDT", "1h")
        return base, data.get("rsi")
    with CtxPool(max_workers=min(5, max(1, len(selected)))) as pool:
        return dict(pool.map(one, selected)) if selected else {}


def _holding_quality(technical, verdict):
    rsi, ma5, ma10 = (technical.get(k) for k in ("rsi", "ma5", "ma10"))
    if rsi is None or ma5 is None or ma10 is None: return "N/A"
    if str(verdict).upper() in ("SELL", "STRONG SELL", "KNIFE") or (rsi < 40 and ma5 < ma10):
        return "Weak"
    if ma5 > ma10 and 48 <= rsi <= 70: return "Strong"
    return "Good"


def _market_sentiment_label():
    name = str((STATE.get("market_regime") or {}).get("name") or "").upper()
    if name == "TRENDING_BULLISH": return "Bullish"
    if name == "BEARISH": return "Bearish"
    return "Neutral"


def _px(value):
    """Format a token price without hiding small-price precision."""
    try: value = float(value)
    except (TypeError, ValueError): return "N/A"
    if not math.isfinite(value) or value <= 0: return "N/A"
    if value >= 1000: return f"{value:,.2f}"
    if value >= 1: return f"{value:,.4f}".rstrip("0").rstrip(".")
    if value >= 0.01: return f"{value:.6f}".rstrip("0").rstrip(".")
    if value >= 0.0001: return f"{value:.8f}".rstrip("0").rstrip(".")
    return f"{value:.10g}"


def _fmt_market_cap(value):
    """Compact USD market cap: 1.4M, 356K, 10K; never render a blank field."""
    try: value = float(value)
    except (TypeError, ValueError): return "N/A"
    if value <= 0: return "N/A"
    if value >= 1_000_000_000: return f"{value / 1_000_000_000:.1f}B"
    if value >= 1_000_000: return f"{value / 1_000_000:.1f}M"
    if value >= 1_000: return f"{value / 1_000:.0f}K"
    return f"{value:,.0f}"

def query_coin_all(mid=None):
    back = inline([[("🔙 Query", "q:menu"), ("🏠 Main menu", "m:main")]])
    try:
        rows = sorted(token_universe(True), key=lambda r: float(r[1] or 0), reverse=True)
        if not rows:
            show("🪙 COIN ALL\nBitget catalog is not ready yet.", back, None, mid); return
        qdata = _qual_load()
        _market_cap_map(rows)  # primes CoinGecko coin IDs once for the RSI requests
        selected = rows[:40]
        rsi_map = _query_rsi_map([r[0] for r in selected], limit=40)
        verdict_map = {}
        def _classify_coin(row):
            b, chg, vol, price = row
            return b, _query_stage_verdict(f"{b}/USDT", float(chg or 0), qdata)[0]
        with CtxPool(max_workers=min(8, max(1, len(selected)))) as pool:
            verdict_map = dict(pool.map(_classify_coin, selected)) if selected else {}
        head = f"{'Coin':<12} {'24H %':>8} {'RSI':>6} Verdict"
        body = []
        for b,chg,vol,price in rows:
            rv = rsi_map.get(b)
            verdict = verdict_map.get(b, "N/A")
            body.append(f"{str(b)[:12]:<12} {float(chg or 0):>+7.2f}% {f'{rv:.1f}' if rv is not None else 'N/A':>6} {verdict}")
        txt = f"🪙 COIN ALL · {len(rows)} Bitget spot USDT coins\nSorted by 24H change · highest first\n<pre>{html.escape(head + chr(10) + chr(10).join(body))}</pre>\nRSI from CoinGecko only; up to 40 top rows are refreshed per screen, other unavailable values show N/A. Verdict is the bot's current read-only six-stage assessment.\n____________"
        show(txt, back, "HTML", mid)
    except Exception as e:
        show(f"🪙 COIN ALL: ❌ {str(e)[:120]}", back, None, mid)


def _query_stage_verdict(sym, pct, qdata):
    # Querying is read-only: it never starts a Paper Mode test or marks a coin for execution.
    pre = qualification_stages(sym)
    stages = pre.get("stages") or []
    price, ma5 = pre.get("price"), pre.get("ma5")
    if price is not None and ma5 is not None and pct is not None and pct <= -8.0 and price < ma5:
        return "KNIFE", "24H decline of at least 8% with price below 1H MA5"
    if not pre.get("data_ready") or not stages:
        return "WATCH", pre.get("reason", "awaiting complete stage data")
    early = [z for z in stages if z[0] in (1,2,3) and not z[1]]
    late = [z for z in stages if z[0] in (4,5) and not z[1]]
    if early: return "STRONG SELL", "; ".join(z[2] for z in early)
    if late: return "SELL", "; ".join(z[2] for z in late)
    row = qdata.get(sym) or {}
    if row.get("status") == "BUY" and all(z[1] for z in stages):
        return ("STRONG BUY" if row.get("strong") or pre.get("strong") else "BUY"), row.get("reason", "all six stages passed")
    return "WATCH", row.get("reason", "Stages 1–5 passed or are awaiting Stage 6 Paper Mode")


def query_verdict(mid=None):
    back = inline([[("🔙 Query", "q:menu"), ("🏠 Main menu", "m:main")]])
    try:
        all_rows = sorted(token_universe(True), key=lambda r: float(r[2] or 0), reverse=True)
        liquid = [r for r in all_rows if float(r[2] or 0) >= QUAL_MIN_VOLUME_USDT]
        scan_limit = min(len(liquid), max(1, min(QUERY_SCAN, 100)))
        scan = liquid[:scan_limit]
        qdata = _qual_load()
        def classify(market):
            b,pct,vol,price = market
            verdict,why = _query_stage_verdict(f"{b}/USDT",float(pct or 0),qdata)
            return (verdict,b,price,pct,why,vol)
        with CtxPool(max_workers=min(8,max(1,len(scan)))) as pool:
            classified = list(pool.map(classify,scan)) if scan else []
        scanned = {z[1] for z in classified}
        # Stage 3 is an explicit liquidity gate: every catalogued coin below the
        # required quote volume receives STRONG SELL without additional API calls.
        for b,pct,vol,price in all_rows:
            if float(vol or 0) < QUAL_MIN_VOLUME_USDT:
                classified.append(("STRONG SELL",b,price,pct,
                                   f"Stage 3 failed: 24H quote volume below {QUAL_MIN_VOLUME_USDT:,.0f} USDT",vol))
            elif b not in scanned:
                classified.append(("WATCH",b,price,pct,
                                   "Not yet evaluated in this screen scan; awaiting six-stage check",vol))
        order = {"STRONG BUY":0,"BUY":1,"WATCH":2,"SELL":3,"STRONG SELL":4,"KNIFE":5}
        classified.sort(key=lambda z:(order.get(z[0],9),-float(z[3] or 0),-float(z[5] or 0)))
        if not classified:
            show("🧭 VERDICT\nNo coins are currently listed in the Bitget catalog.",back,None,mid); return
        rsi_map = _query_rsi_map([z[1] for z in classified], limit=40)
        icons = {"STRONG BUY":"🟢","BUY":"🟢","WATCH":"🟡","SELL":"🔴","STRONG SELL":"🔴","KNIFE":"⚠️"}
        blocks = []
        for verdict,b,price,pct,why,vol in classified:
            rv = rsi_map.get(b)
            price_text = _px(float(price)) if price is not None and float(price) > 0 else "N/A"
            rsi_text = f"{float(rv):.1f}" if rv is not None else "N/A"
            blocks.append(
                f"🪙 {b} · 24H {float(pct or 0):+.2f}% · Price {price_text} · RSI {rsi_text} · {verdict}\n"
                f"{str(why or '')[:160]}"
            )
        txt=(f"🧭 VERDICT · {len(classified)} coins\n"
             f"Six-stage scan: {len(scanned)} of {len(liquid)} liquidity-qualified coins checked; lower-volume coins fail Stage 3.\n"
             "Sorted: STRONG BUY → BUY → WATCH → SELL → STRONG SELL → KNIFE\n\n"
             + "\n".join(blocks)
             + "\nRSI is from CoinGecko; up to 40 coin values are refreshed per screen, and unavailable values show N/A. BUY requires all six stages, including the 30-minute Paper Mode. This view is read-only.")
        show(txt,back,None,mid)
    except Exception as e:
        show(f"🧭 VERDICT: ❌ {str(e)[:120]}",back,None,mid)

def query_verdict_buy(mid=None):
    back = inline([[("🔙 Query", "q:menu"), ("🏠 Main menu", "m:main")]])
    try:
        uni = {r[0]:r for r in token_universe(True)}
        candidates = []
        qdata = _qual_load()
        for sym,row in qdata.items():
            if row.get("status") != "BUY": continue
            b=sym.split("/")[0]; market=uni.get(b)
            if not market: continue
            try:
                pre=qualification_stages(sym)
                if not pre.get("passed"): continue
                verdict="STRONG BUY" if row.get("strong") or pre.get("strong") else "BUY"
                candidates.append((b,market[3],market[1],verdict))
            except Exception:
                continue
        candidates.sort(key=lambda z:float(z[2] or 0),reverse=True)
        if not candidates:
            show("🟢 VERDICT BUY\nNo current BUY candidates have passed all six stages and remain valid.", back, None, mid); return
        market_rows = token_universe(True)
        caps = _market_cap_map(market_rows)
        rsi_map = _query_rsi_map([z[0] for z in candidates], limit=40)
        head=f"{'Coin':<12} {'24H Cap':>10} {'RSI':>6} Verdict"
        body=[f"{b[:12]:<12} {_fmt_market_cap(caps.get(b)):>10} {f'{rsi_map[b]:.1f}' if rsi_map.get(b) is not None else 'N/A':>6} {v}" for b,p,chg,v in candidates]
        show(f"🟢 VERDICT BUY · {len(candidates)} valid candidates\n<pre>{html.escape(head + chr(10) + chr(10).join(body))}</pre>\nMarket cap and RSI are CoinGecko data; unavailable values show N/A. Only current BUY candidates are shown; execution still rechecks wallet, fees and risk limits.\n____________", back, "HTML", mid)
    except Exception as e:
        show(f"🟢 VERDICT BUY: ❌ {str(e)[:120]}", back, None, mid)


def query_individual_analysis(query, mid=None):
    base, near = _find_base(query)
    back = inline([[("🔙 Query", "q:menu"), ("🏠 Main menu", "m:main")]])
    if not base:
        rows = [[(b, f"qi:{b}") for b in near[:3]]] if near else []
        show(f"🔬 INDIVIDUAL ANALYSIS\nNo Bitget spot USDT market for '{str(query)[:20].upper()}'.", inline(rows + [[("🔙 Query", "q:menu")]]), None, mid); return
    sym=f"{base}/USDT"
    try:
        t=exchange.fetch_ticker(sym) or {}
        price=float(t.get("last") or 0)
        pct = float(t.get("percentage") or 0)
        cap = _market_cap_map([(base, pct, float(t.get("quoteVolume") or 0), price)]).get(base)
        one=holdings_technical_metrics(sym, "1h")
        four=holdings_technical_metrics(sym, "4h")
        qrow=(_qual_load().get(sym) or {})
        verdict, _why = _query_stage_verdict(sym, pct, _qual_load())
        rsi = one.get("rsi")
        head=f"{'Timeframe':<10} {'RSI':>7} {'MA5':>13} {'MA10':>13}"
        def _tech_row(label, data):
            rv, ma5, ma10 = data.get("rsi"), data.get("ma5"), data.get("ma10")
            return f"{label:<10} {('%.1f'%rv) if rv is not None else 'N/A':>7} {_px(ma5) if ma5 is not None else 'N/A':>13} {_px(ma10) if ma10 is not None else 'N/A':>13}"
        rows_tech = _tech_row("1H", one) + chr(10) + _tech_row("4H", four)
        rows=[[("📋 Full analysis",f"analyze:{base}")]]
        if qrow.get("status")=="BUY": rows.append([("⭐ Mark BUY for execution",f"qb:{base}")])
        rows.append([("🔙 Query","q:menu"),("🏠 Main menu","m:main")])
        source_note = (f"1H source: {one.get('source')} · {one.get('timestamp') or 'no timestamp'}\n"
                       f"4H source: {four.get('source')} · {four.get('timestamp') or 'no timestamp'}")
        show(f"🔬 INDIVIDUAL COIN ANALYSIS · {sym}\n24H market cap: {_fmt_market_cap(cap)}\nBitget price: {_px(price)}\nRSI: {f'{rsi:.1f}' if rsi is not None else 'N/A'}\nVerdict: {verdict}\n\nON-DEMAND TECHNICALS\n<pre>{html.escape(head + chr(10) + rows_tech)}</pre>\n{html.escape(source_note)}\nSix-stage status: {qrow.get('status','NOT QUALIFIED')}\n{qrow.get('reason','No completed qualification record yet.')}\n____________", inline(rows), "HTML", mid)
    except Exception as e:
        show(f"🔬 {sym}: ❌ {str(e)[:120]}", back, None, mid)


def verdict_query(f=None, mid=None):
    query_verdict(mid)

def market_query(kind, n=8, mid=None):
    back = inline([[("🧭 Help", "a:qhelp"), ("🌐 Market", "m:market"), ("💼 Holdings", "pf:r")]])
    if kind == "help": query_menu(mid); return
    if kind == "coin_all": query_coin_all(mid); return
    if kind == "verdict_buy": query_verdict_buy(mid); return
    if kind == "individual": coin_picker(mid); return
    if kind == "filter": market_filter(n, mid); return
    if kind == "verdict": query_verdict(mid); return
    try:
        base_rows = token_universe(True)
        held = {p["symbol"].split("/")[0] for p in get_positions()}
        title = _Q_LABEL[kind]; note = ""
        if kind == "volume":
            out = _timed(sorted(base_rows, key=lambda r: r[2], reverse=True)[:n], n)
        else:
            if kind in ("early", "good"): pool = sorted([r for r in base_rows if -3 <= r[1] < 15], key=lambda r: r[2], reverse=True)
            elif kind in ("late", "overbought"): pool = sorted([r for r in base_rows if r[1] >= 5], key=lambda r: r[1], reverse=True)
            elif kind == "oversold": pool = sorted([r for r in base_rows if r[1] <= 0], key=lambda r: r[1])
            else: pool = sorted(base_rows, key=lambda r: r[2], reverse=True)
            tm = _timed(pool, QUERY_SCAN)
            if kind == "early": out = [x for x in tm if x[5] == "EARLY"]
            elif kind == "late": out = [x for x in tm if x[5] == "LATE"]
            elif kind == "neutral": out = [x for x in tm if x[5] == "NEUTRAL"]
            elif kind == "overbought": out = sorted([x for x in tm if x[3] is not None and x[3] >= 70], key=lambda x: -x[3])
            elif kind == "oversold": out = sorted([x for x in tm if x[3] is not None and x[3] <= 32], key=lambda x: x[3])
            else:
                out = [x for x in tm if x[5] == "EARLY"]
                if len(out) < 3: out += [x for x in tm if x[5] == "NEUTRAL" and x[3] is not None and 45 <= x[3] <= 65 and x[4] is not None and 0 <= x[4] <= 3][:5]
                note = "Good = early uptrend, RSI not stretched, real volume."
            out = out[:n]
            note = (note + " " if note else "") + f"Checked {len(tm)} of the top {len(base_rows)} Bitget tokens (stocks/ETFs excluded)."
        if not out: show(f"🧭 {title.upper()}\nNothing matches right now.\n{note}".strip(), back, None, mid); return
        icon = {"EARLY": "🟢", "NEUTRAL": "🟡", "LATE": "🔴"}
        body = "\n".join(f"{('★' if b in held else ' ')}{b[:7]:<7} {_px(p):>9} {c:>+6.1f}% {('%.0f' % r) if r is not None else '—':>3} {('%+.1f%%' % e) if e is not None else '—':>6} {icon.get(lab, '')}" for b, p, c, r, e, lab, v in out)
        head = f"{' Coin':<8} {'Price':>9} {'24H':>7} {'RSI':>3} {'vsMA20':>6}"
        show(f"🧭 <b>{title.upper()}</b> · {len(out)} found\n<pre>{html.escape(head + chr(10) + body)}</pre>\n🟢 early  🟡 neutral  🔴 late  ★ you hold it" + (f"\n{note}" if note else "") + "\nType a coin name for its full check.", back, "HTML", mid)
    except Exception as e: show(f"🧭 {kind}: ❌ {str(e)[:120]}", back, None, mid)

def search_coin(query, mid=None):
    base, near = _find_base(query)
    back = [("🔍 Search again", "a:search"), ("🌐 Market", "m:market")]
    if not base:
        rows = ([[(b, f"sq:{b}") for b in near[:3]], [(b, f"sq:{b}") for b in near[3:6]]] if near else []) + [back]
        stock = is_stock_token(re.sub(r"[^A-Z0-9]", "", str(query).upper().replace("/USDT", "")))
        if stock: show(f"🔍 SEARCH\n{str(query)[:20].upper()} is a tokenized stock/ETF, not a crypto token. The bot does not handle stocks.", inline([back]), None, mid); return
        show(f"🔍 SEARCH\nNo Bitget spot USDT market for '{str(query)[:20]}'." + ("\nDid you mean:" if near else "") , inline([r for r in rows if r]), None, mid); return
    sym = f"{base}/USDT"
    try: t = exchange.fetch_ticker(sym)
    except Exception as e: show(f"🔍 {sym}\n❌ {str(e)[:120]}", inline([back]), None, mid); return
    price = float(t.get("last") or 0); pct = float(t.get("percentage") or 0)
    cap = _market_cap_map([(base, pct, float(t.get("quoteVolume") or 0), price)]).get(base)
    technical = holdings_technical_metrics(sym, "1h")
    rsi = technical.get("rsi")
    verdict, _why = _query_stage_verdict(sym, pct, _qual_load())
    lines = [f"🔍 INDIVIDUAL COIN SEARCH · {sym}", "━━━━━━━━━━",
             f"24H market cap: {_fmt_market_cap(cap)}",
             f"Price: ${_px(price)}" if price else "Price: unavailable",
             f"RSI: {rsi:.1f}" if rsi is not None else "RSI: N/A",
             f"Verdict: {verdict}"]
    if is_untradable(sym): lines.append("⚠️ Bitget refused this coin through the bot's API; buy it in the Bitget app.")
    show("\n".join(lines + ["____________"]), inline([[("🔬 Full analysis", f"analyze:{base}")], back]), None, mid)

def paper_screen(mid=None, note=""):
    if PAPER["on"]:
        w, eq, start, n = paper_summary()
        txt = (f"📝 PAPER MODE · ON\n━━━━━━━━━━\nVirtual account: ${eq:,.2f} (started ${start:,.0f}) · {((eq / start - 1) * 100 if start else 0):+.2f}%\n"
               f"Open {len(get_positions())}/{MAX_OPEN_POSITIONS} · closed trades {n}\nFees {_fee_rate('BTC/USDT') * 100:.2f}% per side + {PAPER_SLIPPAGE_PCT:g}% slippage per fill. Real orders are blocked.\n"
               "Same gates, AI, sizing, stops and take-profits as live.")
        rows = [[("📊 Paper report", "a:pnl"), ("💼 Holdings", "pf:r")], [("♻️ Reset account", "pp:reset")]]
        if LIVE_TRADING_ENABLED: rows.append([("⚠️ Enable LIVE mode (10% cap)", "pp:off")])
        else: txt += "\n\nLive mode is locked until LIVE_TRADING_ENABLED=1 is configured in Render."
        rows.append([("🔙 Setting", "m:setting")])
    else:
        txt = ("⚠️ LIVE MODE · ON\n━━━━━━━━━━\nReal Bitget orders are enabled. All open bot-tracked live positions share a 10% aggregate allocation cap based on available USDT capital.\n"
               f"Tracked live positions: {len(get_positions())}/{MAX_OPEN_POSITIONS}. Existing wallet coins are not auto-adopted or sold.\n"
               + ("🚨 New buys are locked until every tracked live position has a verified exchange stop." if STATE.get("live_stop_gate") else "🛡 Live stop verification gate: clear."))
        rows = [[("📝 Switch to Paper", "pp:on")], [("🔙 Setting", "m:setting")]]
    show((note + "\n\n" if note else "") + txt, inline(rows), None, mid)

def scancfg_text():
    return (f"🔭 SCANNER CONFIG\nWorkers: {SCAN_WORKERS} (max 16)\nRate cap: {SCAN_RPS:g} requests/s\nPullback candidates: {PULLBACK_MAX_CANDIDATES}\nMomentum candidates: {MOMENTUM_MAX_CANDIDATES}\nPullback cycle every {SCAN_SECONDS}s\nMomentum scan every {MOMENTUM_SCAN_SECONDS}s\n\n"
            f"Default buy allocation: first successful buy ${DEFAULT_TRADE_USDT:.2f}, later default buys use remaining available USDT within risk limits. Fees are included.\n"
            f"Portfolio exposure cap: {MAX_PORTFOLIO_EXPOSURE_PCT:.0f}% of equity; planned downside cap {MAX_PORTFOLIO_DOWNSIDE_RISK_PCT:.1f}% (MAX_PORTFOLIO_EXPOSURE_PCT / MAX_PORTFOLIO_DOWNSIDE_RISK_PCT)\n\n"
            "These are set in Render environment variables (SCAN_WORKERS, SCAN_RPS, PULLBACK_MAX_CANDIDATES, MOMENTUM_MAX_CANDIDATES, MAX_PORTFOLIO_EXPOSURE_PCT) because a wrong value can get the API key rate-limited.")

_BACK = lambda m: inline([[("🔙 Back", f"m:{m}"), ("🏠 Main menu", "m:main")]])

def menu_callback(data, use):
    """Returns True when the tap belongs to the menu system."""
    if data.startswith("m:"):
        n = data[2:]
        if n in MENUS or n == "main": show_menu(n, use)
        elif n == "buy": buy_menu(use)
        elif n == "sell": sell_menu(use)
        elif n == "shortcuts": shortcut_screen(None, use)
        elif n == "paper": paper_screen(use)
        elif n == "advanced": show_menu("advanced", use)
        else: return False
    elif data.startswith("a:"):
        a = data[2:]
        screens = {"dash": (dashboard_text, "menu", None), "pos": (positions_text, "menu", None), "tracked": (tracked_coins_text, "menu", None), "hist": (history_text, "menu", "HTML"), "pnl": (pnl_text, "menu", None),
                   "scanh": (scan_history_text, "system", "HTML"), "exch": (exchange_text, "system", None), "emerg": (emergency_text, "system", None),
                   "act": (activity_text, "system", None), "funnel": (funnel_text, "system", None), "coins": (coins_text, "system", None), "err": (errors_text, "system", None), "scancfg": (scancfg_text, "setting", None)}
        if a == "coins":
            show(coins_text(), inline([[("Refresh prices + technicals", "rt:confirm")], [("Back", "m:system"), ("Main menu", "m:main")]]), None, use)
        elif a in screens:
            fn, back, mode = screens[a]; show(fn(), _BACK(back), mode, use)
        elif a == "newl": newtok_screen(use)
        elif a == "dust": bgb_dust_screen(use)
        elif a == "qhelp": query_menu(use)
        elif a == "ask": handle_command("/chat")
        elif a == "search":
            STATE["await_search"] = time.time()
            show("🔍 SEARCH COIN\nType any coin from the Bitget spot market in the message box below (e.g. SOL, PEPE, FUEL). You can also type: looking good, early entry, late entry, overbought, oversold.\nYou get price, RSI, 24H % and the verdict: EARLY ENTRY, LATE ENTRY, NEUTRAL or OVERBOUGHT.", inline([[("🌐 Market", "m:market")]]), None, use)
        elif a == "cancel": cancel_orders_screen(use)
        elif a == "coin": coin_picker(use)
        else: return False
    elif data.startswith("cg:"):
        g = data[3:]
        if g in CFG_GROUPS: cfg_screen(g, use)
    elif data.startswith("cf:"):
        _, k, op, g = (data.split(":") + ["", "", ""])[:4]
        if k in CFG:
            if op in ("+", "-", "t"): cfg_change(k, op)
            if g in CFG_GROUPS: cfg_screen(g, use)
    elif data.startswith("sc:"):
        p = data.split(":")
        if len(p) == 2 and p[1] in ("1", "2"): shortcut_screen(p[1], use)
        elif len(p) == 3 and p[1] in ("1", "2") and p[2] in SHORTCUT_CATALOG:
            cur = get_shortcuts(); cur[int(p[1]) - 1] = p[2]; kv_set("shortcuts", json.dumps(cur)); ensure_keyboard(True); shortcut_screen(None, use)
    elif data == "dr:ask":
        show("🧹 DATA RESET\nClears stored market prices and technical-indicator data only, then refetches fresh data.\nKept: positions, trade history, exclusions, trading settings, saved records.\nThe automatic 24-hour reset cycle keeps its own clock.\n" + price_technical_reset_status(),
             inline([[("✅ Confirm reset", "dr:go"), ("✖ Cancel", "m:setting")]]), None, use)
    elif data == "dr:go":
        try:
            if kv_get("price_tech_reset_enabled", "0") != "1":      # first tap: reset now and start the automatic 24-hour cycle from this moment
                start_price_technical_reset(); msg = "✅ Data reset done. Prices and technical data are refetching.\nAutomatic reset now runs every 24 hours from this tap.\nPositions, trade history, exclusions and settings are unchanged."
            else: manual_data_reset(); msg = "✅ Data reset done. Prices and technical data are refetching.\nPositions, trade history, exclusions and settings are unchanged."
        except Exception as e: msg = f"❌ Data reset failed: {str(e)[:120]}"
        show(msg + "\n" + price_technical_reset_status(), inline([[("⚙️ Settings", "m:setting")]]), None, use)
    elif data == "rt:confirm":
        show("START DAILY PRICE + TECHNICAL RESET?\nRefreshes coin prices and technical indicators now, then every 24 hours from confirmation. It does NOT reset phone settings, trading settings, positions, trade history, or coin-exclusion filters.",
             inline([[("Confirm and start", "rt:start"), ("Cancel", "a:coins")]]), None, use)
    elif data == "rt:start":
        status = start_price_technical_reset()
        show("Price and technical refresh started.\n" + status, inline([[("Coin Database", "a:coins"), ("System", "m:system")]]), None, use)
    elif data.startswith("pp:"):
        a = data[3:]
        if a == "on": ok, msg = set_paper(True); paper_screen(use, msg)
        elif a == "off":
            if not LIVE_TRADING_ENABLED:
                paper_screen(use, "⛔ Live mode is locked. Set LIVE_TRADING_ENABLED=1 in Render first.")
            else:
                show("⚠️ ENABLE REAL LIVE TRADING?\n\nThe bot will send real Bitget orders. All open bot-tracked positions share a strict 10% aggregate allocation cap. Existing wallet coins will not be auto-adopted or sold. Live positions must have verified exchange stops; new buys lock if stop verification fails.", inline([[("⚠️ Confirm LIVE mode", "pp:offy"), ("✖ Cancel", "m:paper")]]), None, use)
        elif a == "offy": ok, msg = set_paper(False); paper_screen(use, msg)
        elif a == "reset": show("♻️ RESET PAPER ACCOUNT?\nVirtual positions, trades and balance are erased. Your real account is not touched.", inline([[("✅ Yes, reset", "pp:resety"), ("✖ Cancel", "m:paper")]]), None, use)
        elif a == "resety": ok, msg = paper_reset(); paper_screen(use, msg)
    elif data.startswith("sq:"): STATE.pop("await_search", None); search_coin(data[3:], use)
    elif data.startswith("pr:"):
        if data[3:] in PROFILES: set_profile(data[3:])
        cfg_screen("freq", use)
    elif data.startswith("sl:"): sell_confirm(data[3:].upper(), use)
    elif data.startswith("sy:"):
        parts = data[3:].split(":"); b = parts[0].upper(); mode = parts[1] if len(parts) > 1 else "all"
        if mode.startswith("u"):
            amt = float(mode[1:]); show(f"💸 Selling ${amt:g} of {b}…", _BACK("tool"), None, use); sell_do(b, usdt=amt)
        else:
            show(f"💸 Selling all {b}…", _BACK("tool"), None, use); sell_do(b, pct=100.0)
    elif data.startswith("bz:"):
        base = data[3:].upper(); show(f"🛒 Buying {base} with automatic risk-based sizing…", _BACK("tool"), None, use)
        try: execute_manual_buy(f"{base}/USDT", None)
        except Exception as e: send_alert(f"❌ MANUAL BUY NOT EXECUTED: {base}/USDT\n{str(e)[:220]}", layer="alert")
    elif data.startswith("by:"):
        try:
            _, base, amt = data.split(":"); base = base.upper(); amount = None if amt.lower() == "auto" else float(amt)
        except Exception: return True
        show(f"🛒 Buying {base} with {'automatic risk-based sizing' if amount is None else f'${amount:g} maximum spend'}…", _BACK("tool"), None, use)
        try: execute_manual_buy(f"{base}/USDT", amount)
        except Exception as e: send_alert(f"❌ MANUAL BUY NOT EXECUTED: {base}/USDT\n{str(e)[:220]}", layer="alert")
    elif data == "cx:go":
        n = cancel_orphans(); show(f"🧹 Cancelled {n} stray order(s).", _BACK("tool"), None, use)
    else: return False
    return True

def handle_command(txt):
    global BOT_PAUSED
    raw = txt.strip(); low = raw.lower(); low = BUTTONS.get(low, low); cmd, _, arg = low.partition(" ")
    if STATE.get("await_long_term_paper_buy") and not low.startswith("/"):
        STATE.pop("await_long_term_paper_buy", None)
        try:
            parts = [x.strip() for x in raw.split("|", 1)]
            if len(parts) != 2: raise ValueError("Send SYMBOL | TOTAL USDT DEBIT")
            result = long_term_paper_buy(parts[0], float(parts[1]))
            show("🧪 LONG-TERM PAPER BUY FILLED\n" + f"{result['symbol']} · {result['quantity']:.8g} · {result['price']:.8g} USDT\nVirtual debit: {result['debit_usdt']:.2f} USDT · fee: {result['fee_usdt']:.4f} USDT\nCycle: {result['cycle_no']} · order: {result['order_id']}\n\n" + long_term_dashboard_text(), long_term_menu_kb())
        except Exception as e: show(f"⛔ Paper buy not placed: {str(e)[:180]}", long_term_menu_kb())
        return
    if STATE.get("await_long_term_paper_sell") and not low.startswith("/"):
        STATE.pop("await_long_term_paper_sell", None)
        try:
            result = long_term_paper_sell(raw)
            show("🧾 LONG-TERM PAPER SELL FILLED\n" + f"{result['symbol']} · {result['quantity']:.8g} · {result['price']:.8g} USDT\nNet proceeds: {result['proceeds_usdt']:.2f} USDT · realised PnL: {result['net_pnl_usdt']:+.2f} USDT\nReason: {result['reason']}\n\n" + long_term_dashboard_text(), long_term_menu_kb())
        except Exception as e: show(f"⛔ Paper sell not placed: {str(e)[:180]}", long_term_menu_kb())
        return
    if STATE.get("await_long_term_mark") and not low.startswith("/"):
        STATE.pop("await_long_term_mark", None)
        try:
            parts = [x.strip() for x in raw.split("|")]
            parts += [""] * (7 - len(parts))
            symbol = long_term_mark_coin(parts[0], chain=parts[1], contract_address=parts[2],
                                         coingecko_id=parts[3], defillama_slug=parts[4], github_repo=parts[5],
                                         official_disclosure_url=parts[6])
            show("🌱 LONG TERM\n" + f"✅ {symbol} added to the research list. No order was placed and no funds were allocated.\n\n" + long_term_dashboard_text(), long_term_menu_kb())
        except Exception as e:
            show(f"❌ Could not mark coin: {str(e)[:160]}", long_term_menu_kb())
        return

    if cmd == "/start":
        ensure_keyboard(True); STATE["ui_mode"] = None
        show(menu_text(), menu_kb(), None)
    elif cmd in ("/portfolio", "/holdings", "/status", "/reserve", "/positions"): show_portfolio()
    elif cmd == "/release_reserve":
        try:
            result = release_protected_reserve()
            show(result + "\n\n" + holdings_text(), inline([[("🔒 Re-lock reserve", "rs:lock"), ("🔄 Refresh", "pf:r")], [("⚙️ System", "sys:panel")]]), None)
        except Exception as e:
            send_alert(f"❌ Could not release protected reserve: {str(e)[:160]}", layer="out")
    elif cmd == "/lock_reserve":
        result = lock_protected_reserve()
        show(result + "\n\n" + holdings_text(), inline([[("🔓 Release reserve", "rs:release"), ("🔄 Refresh", "pf:r")], [("⚙️ System", "sys:panel")]]), None)
    elif cmd == "/markets": buy_menu()
    elif cmd in ("/dust", "/convertbgb"):
        if arg.strip().lower() in ("confirm", "yes"):
            bgb_dust_convert()
        elif arg.strip().lower() == "cancel":
            STATE.pop("bgb_dust_pending", None)
            show("BGB conversion cancelled. No assets were converted.", inline([[ ("🛠 Tools", "m:tool"), ("📋 Menu", "m:main") ]]))
        else:
            bgb_dust_screen()
    elif cmd == "/system": system_panel()
    elif cmd in ("/next", "/prev", "next", "prev"):
        pg = STATE.get("pg")
        if pg: show(pg["text"], pg["kb"], pg.get("mode"), None, page=STATE.get("pg_i", 0) + (1 if cmd.endswith("next") else -1))
    elif cmd == "/menu": go_main_menu()
    elif cmd == "/exit": exit_all()
    elif cmd == "/search":
        if arg.strip(): search_coin(arg)
        else: STATE["await_search"] = time.time(); show("🔍 SEARCH COIN\nType a coin name (e.g. SOL).", inline([[("🌐 Market", "m:market")]]))
    elif cmd == "/tracked": show(tracked_coins_text(), nav_kb())
    elif cmd == "/pnl": show(pnl_text(), nav_kb())
    elif cmd == "/history": show(history_text(), nav_kb(), "HTML")
    elif cmd == "/sell": sell_command(arg.strip())
    elif cmd == "/dca":
        coin = (arg or "").strip().upper().split("/")[0]
        if not re.fullmatch(r"[A-Z0-9]{2,15}", coin):
            send_alert("Usage: /DCA COIN  (example: /DCA SOL). The bot calculates the add-on amount from live balance and risk limits.", layer="out")
        elif is_stock_token(coin):
            send_alert(f"⛔ {coin} is a tokenized stock/ETF; DCA is not available for it.", layer="out")
        elif f"{coin}/USDT" not in exchange.markets or not market_is_active_spot_usdt(f"{coin}/USDT"):
            send_alert(f"⛔ {coin}/USDT is not an active eligible Bitget spot market.", layer="out")
        elif not any(p.get("symbol") == f"{coin}/USDT" for p in get_positions()):
            send_alert(f"⛔ You do not currently hold {coin}; /DCA only adds to an existing position.", layer="out")
        else:
            send_alert(f"⏳ DCA requested for {coin}. Calculating the add-on amount from available USDT, position room and portfolio risk limits…", layer="alert")
            try:
                ok = execute_manual_buy(f"{coin}/USDT", None)
                if not ok: send_alert(f"⛔ DCA for {coin} was not placed; see the Alerts layer for the safety/risk reason.", layer="out")
            except Exception as e:
                send_alert(f"❌ DCA {coin} not executed: {str(e)[:180]}", layer="out")
    elif cmd == "/momentum": show(momentum_text(), momentum_kb())
    elif cmd == "/chat":
        chat_exit() if STATE.get("chat_mode") else chat_enter()
    elif cmd in ("/newchat", "/clearchat"): clear_chat()
    elif cmd == "/stats": send_alert(stats_text())
    elif cmd == "/gates": send_alert(gates_text())
    elif cmd == "/coins": show(coins_text(), _BACK("system"), None)
    elif cmd in ("/allow", "/block"):
        coin = (arg or "").strip().upper().split("/")[0]
        if not re.fullmatch(r"[A-Z0-9]{2,15}", coin): show(f"Use: {cmd} COIN   (example: {cmd} RAVE)", _BACK("system"), None)
        else:
            add, drop = ("stock_allow", "stock_block") if cmd == "/allow" else ("stock_block", "stock_allow")
            a_, d_ = _kv_set_of(add) | {coin}, _kv_set_of(drop) - {coin}
            kv_set(add, json.dumps(sorted(a_))); kv_set(drop, json.dumps(sorted(d_))); STATE["tok"] = None; _KVS.clear()
            try: token_universe(True)
            except Exception as _e: _swallow(_e)
            show(f"✅ {coin} is now treated as " + ("a real crypto token (the bot may trade it)." if cmd == "/allow" else "a tokenized stock (the bot skips it)."), _BACK("system"), None)
    elif cmd == "/plan": show(plan_text(), _BACK("system"), None)
    elif cmd == "/why":
        coin = (arg or "").strip()
        show(why_text(coin) if coin else "Send /why COIN, for example /why RCB", _BACK("system"), None)
    elif cmd == "/backup":
        show(backup_now(True) + "\n" + backup_status(), inline([[("🖥 System", "m:system"), ("💼 Holdings", "pf:r")]]), None)
    elif cmd == "/audit": run_audit()
    elif cmd == "/health": send_alert(health_text())
    elif cmd == "/fixai":
        res = repair_all(True); STATE["last_fixai"] = time.time()
        send_alert("🛠 AI SELF-REPAIR\n" + ("\n".join(("✅ " if st == "fixed" else "🟢 " if st == "ok" else "⚠️ ") + m for st, m in res) or "Nothing to repair."))
    elif cmd == "/doctor": ai_doctor(manual=True)
    elif cmd == "/balance":
        try: send_alert(f"💰 Free USDT: ${exchange.fetch_balance()['free'].get('USDT', 0):.2f}")
        except Exception as e: send_alert(f"❌ {str(e)[:150]}")
    elif cmd == "/pause":
        with EXEC_LOCK:
            BOT_PAUSED = True; kv_set("bot_paused", "1")
        send_alert("⏸ Paused. This state survives a restart.")
    elif cmd == "/resume":
        with EXEC_LOCK:
            BOT_PAUSED = False; STATE["breaker"] = False; STATE["errors"] = []
            kv_set("bot_paused", "0"); kv_set("circuit_breaker", "0")
        send_alert("▶️ Resumed. Pause and breaker states cleared by explicit command.")
    elif cmd == "/break":
        PENDING.update(action="/break", t=time.time())
        send_alert("⚠️ Send /confirm within 2 min to sell everything and pause.")
    elif cmd == "/confirm":
        if PENDING["action"] and time.time() - PENDING["t"] < 120:
            a = PENDING["action"]; PENDING.update(action=None)
            if a == "/break": do_break()
            else: send_alert("Unknown pending action.")
        else: send_alert("Nothing to confirm.")
    elif cmd == "/buy":
        parts = arg.upper().split()
        if not parts: buy_menu(); return
        if len(parts) > 2:
            send_alert("Usage: /buy COIN or /buy COIN AMOUNT (USDT ceiling).", layer="out"); return
        sym = f"{parts[0]}/USDT"
        try:
            amount = float(parts[1]) if len(parts) > 1 else None
            if amount is not None and (not math.isfinite(amount) or amount <= 0): raise ValueError("Amount must be a positive USDT value")
            execute_manual_buy(sym, amount)
        except Exception as e:
            send_alert(f"❌ MANUAL BUY NOT EXECUTED: {sym}\n{str(e)[:220]}", layer="out")
    elif cmd == "/advice":
        coin = arg.strip().upper()
        if not coin: send_alert("Usage: /advice COIN"); return
        sym = coin if "/" in coin else f"{coin}/USDT"
        if is_stock_token(sym.split("/")[0]): send_alert(f"{sym} is a tokenized stock/ETF, not a crypto token. The bot does not handle stocks."); return
        if sym not in exchange.markets: send_alert(f"No {sym} market."); return
        t = exchange.fetch_ticker(sym); decision, reason = manual_ai_comment(sym, t)
        send_alert(f"🧠 AI ADVICE: {sym} — {decision}\n{reason}\nAdvisory only; no trade was placed.")
    elif not raw.startswith("/") and len(raw) >= 2:
        tc = parse_trade_text(raw)
        if tc: trade_text(tc, raw); return
        if STATE.get("chat_mode"):
            _L.ctx = "chat"; chat_room(raw)
        else:
            tech_request = re.fullmatch(r"([A-Z0-9]{2,15})\s+(?:(?:RSI|MA5|MA10)\s*)+", raw.strip().upper())
            if tech_request:
                query_individual_analysis(tech_request.group(1)); return
            waiting_query = time.time() - STATE.get("await_query_coin", 0) < 180
            if waiting_query:
                STATE.pop("await_query_coin", None); query_individual_analysis(raw); return
            waiting = time.time() - STATE.get("await_search", 0) < 180
            if waiting: STATE.pop("await_search", None)
            q = None if waiting else market_intent(raw)
            if q: market_query(*q); return
            base = raw.strip().upper()
            if waiting or (2 <= len(base) <= 10 and base.isalnum() and base not in STABLES and (is_stock_token(base) or f"{base}/USDT" in exchange.markets)): search_coin(raw)
            else: send_alert("Not in chat room. Type a coin name (e.g. SOL), use 🌐 Market ▸ 🔍 Search Coin, or press 💬 Ask AI.")
    else: send_alert("Unknown command.")

DISPLAY_CB = ("x:", "dr:", "rt:", "mk:", "mkr:", "pf:", "sys:panel", "sys:status", "analyze:", "moms", "pg:", "m:", "a:", "q:", "qi:", "cg:", "cf:", "sc:", "sl:", "sy:", "bz:", "by:", "cx:", "pr:", "sq:", "pp:", "qb:", "mode:", "lt:")

def _claim_display(mid):
    # only a tap on the real output-layer message may edit it; stale older ones are deleted
    if not mid: return None
    mid = int(mid)
    if str(mid) in (str(kv_get("alert_mid")), str(kv_get("kb_mid")), str(kv_get("chat_mid"))) or mid in set(_ids_get("chat_ids")): return None
    cur = kv_get("disp_mid")
    if not cur: kv_set("disp_mid", mid); return mid
    if str(mid) == str(cur): return mid
    tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": mid}, quiet=True)
    return None

def go_main_menu(use=None):
    """Leave AI chat / any active command and show the two-mode selector."""
    if STATE.get("chat_mode"): chat_exit()
    STATE["view"] = "out"; STATE.pop("await_search", None)
    show(menu_text(), menu_kb(), None, use)

def exit_all(use=None):
    """Exit: cancel running display jobs safely (an order already sent to the exchange is never interrupted) and return to the main menu."""
    _L.gen = _new_ui_generation()
    w = STATE.get("work")
    if w: w["done"] = True; STATE["work"] = None
    go_main_menu(use)

def handle_callback(data, mid=None):
    if data in ("x:exit", "chat:exit") or (STATE.get("chat_mode") and data in ("m:main", "m:menu")):
        exit_all(); return
    if STATE.get("chat_mode") and not (data.startswith(("chat:", "cp:", "ci:", "ip:")) or (SINGLE_SCREEN and data == "al:clear")):
        chat_notice(); return
    if SINGLE_SCREEN and (data.startswith("ci:") or data.startswith("ip:")):
        try:
            if data == "ci:open": STATE["view"] = "inbox"; STATE["inbox_page"] = 0; STATE["unread"] = 0
            elif data == "ci:back": STATE["view"] = "chat" if STATE.get("chat_mode") else "out"
            else: STATE["inbox_page"] = int(data[3:])
            screen_render()
        except Exception as e: log(f"inbox: {e}")
        return
    if SINGLE_SCREEN and data == "al:clear":
        kv_set("alert_ring", "[]"); STATE["unread"] = 0; STATE["view"] = "chat" if STATE.get("chat_mode") else "out"; screen_render(); return
    if SINGLE_SCREEN and STATE.get("view") == "inbox" and not STATE.get("chat_mode") and not data.startswith("pa:"): STATE["view"] = "out"      # tapping anything from the inbox returns to the output screen
    if data.startswith("pa:"):                               # legacy proposal buttons are ignored while normal mode is active only
        try: _, a_, pid = data.split(":"); prop_answer(a_ == "y", pid)
        except Exception as e: log(f"proposal answer: {e}")
        return
    if data.startswith("cp:"):                               # browse the AI chat layer
        try: STATE["chat_page"] = int(data[3:]); chat_layer()
        except Exception as e: log(f"chat page: {e}")
        return
    if data.startswith("ci:") or data.startswith("ip:"):     # inbox inside the AI room: open / back / page
        try:
            if data == "ci:open": STATE["chat_view"] = "inbox"; STATE["inbox_page"] = 0; STATE["unread"] = 0
            elif data == "ci:back": STATE["chat_view"] = "chat"
            else: STATE["inbox_page"] = int(data[3:])
            chat_layer()
        except Exception as e: log(f"inbox: {e}")
        return
    if data.startswith("ap:") and mid:                       # browse the Alerts layer (older / newer)
        try: alert_page(int(data[3:]), mid)
        except Exception as e: log(f"alert page: {e}")
        return
    use = _claim_display(mid) if data.startswith(DISPLAY_CB) else None
    w = None
    if use and not (data.startswith(FAST_CB) and data != "m:paper"): w = work_begin(_cb_label(data), use)     # shown at once; result replaces it
    try: _handle_callback(data, mid, use)
    finally: work_end(w)

def _handle_callback(data, mid, use):
    if data == "mode:normal":
        STATE["ui_mode"] = "normal"
        show(normal_menu_text(), normal_menu_kb(), None, use); return
    if data == "mode:longterm":
        for pending in ("await_long_term_mark", "await_long_term_paper_buy", "await_long_term_paper_sell"):
            STATE.pop(pending, None)
        STATE["ui_mode"] = "longterm"
        show(long_term_dashboard_text(), long_term_menu_kb(), None, use); return
    if data == "lt:refresh":
        show("🌱 LONG TERM\nRefreshing mapped public data sources. This does not authorise any trade…",
             long_term_menu_kb(), None, use)
        def _lt_refresh_bg():
            try:
                long_term_refresh_all()
                show(long_term_dashboard_text(), long_term_menu_kb())
            except Exception as e:
                log(f"Long Term refresh: {str(e)[:120]}")
                send_alert(f"⚠️ Long Term data refresh incomplete: {str(e)[:120]}", layer="alert")
        threading.Thread(target=_lt_refresh_bg, daemon=True).start()
        return
    if data == "lt:mark":
        STATE["await_long_term_mark"] = time.time()
        show("🌱 MARK LONG TERM COIN\nSend: SYMBOL | chain | contract address | CoinGecko ID | DefiLlama slug | GitHub owner/repo | official disclosure URL. Unknown fields may be left blank. The official URL must be on the CoinGecko-listed project homepage. This only adds it to research; it does not buy or allocate funds.", inline([[("Cancel", "mode:longterm")]]), None, use); return
    if data == "lt:buy":
        STATE["await_long_term_paper_buy"] = time.time()
        show("🧪 LONG-TERM PAPER BUY\nSend: SYMBOL | TOTAL USDT DEBIT. This spends only the separate virtual paper wallet; all five fundamental criteria must have fresh verified evidence. No exchange order is sent.", inline([[("Cancel", "mode:longterm")]]), None, use); return
    if data == "lt:sell":
        STATE["await_long_term_paper_sell"] = time.time()
        show("🧾 LONG-TERM PAPER SELL\nSend the SYMBOL to close its entire simulated position. This uses a fresh public bid and sends no exchange order.", inline([[("Cancel", "mode:longterm")]]), None, use); return
    if data == "lt:wallet":
        show("💼 LONG-TERM VIRTUAL WALLET\n" + long_term_paper_wallet_text(), long_term_menu_kb(), None, use); return
    if data.startswith("q:"):
        action=data[2:]
        if action=="menu": query_menu(use)
        elif action=="all": query_coin_all(use)
        elif action=="verdict": query_verdict(use)
        elif action=="buy": query_verdict_buy(use)
        elif action=="coin": coin_picker(use)
        return
    if data.startswith("qi:"):
        STATE.pop("await_query_coin",None); query_individual_analysis(data[3:],use); return
    if data == "du:all":
        pending = STATE.get("bgb_dust_pending") or {}
        if not pending.get("coins") or time.time() - float(pending.get("time", 0)) > 300:
            STATE.pop("bgb_dust_pending", None)
            show("⌛ The conversion preview expired. Refresh the eligible list.", inline([[ ("🪙 Refresh dust list", "a:dust") ]]), None, use); return
        pending["selected"] = not bool(pending.get("selected"))
        _bgb_dust_preview(pending, use); return
    if data.startswith(("m:", "a:", "cg:", "cf:", "sc:", "sl:", "sy:", "bz:", "by:", "cx:", "pr:", "sq:", "pp:", "qb:", "dr:", "rt:", "du:")) and menu_callback(data, use): return
    if data == "du:confirm": bgb_dust_convert(use); return
    if data == "du:cancel":
        STATE.pop("bgb_dust_pending", None)
        show("BGB conversion cancelled. No assets were converted.", inline([[ ("🛠 Tools", "m:tool"), ("📋 Menu", "m:main") ]]), None, use); return
    if data.startswith("nb:"):
        try: _, b, amt = data.split(":"); b = b.upper(); amt = float(amt)
        except Exception: return
        try: open_new_token(f"{b}/USDT", amt)
        except UntradableError as e: send_alert(f"🚫 NEW-TOKEN BUY SKIPPED {b}/USDT: {e}", layer="alert")
        except Exception as e: send_alert(f"❌ NEW-TOKEN BUY NOT EXECUTED: {b}/USDT\n{str(e)[:200]}", layer="alert")
        return
    if data in ("pf:r", "sys:status"): _TICKS["t"] = 0
    if data.startswith("mk:") or data.startswith("mkr:"):
        try: n = int(data.split(":")[1])
        except Exception: n = 0
        buy_menu(use)
    elif data.startswith("pg:"):
        pg = STATE.get("pg")
        if pg:
            try: i = int(data[3:])
            except Exception: i = 0
            show(pg["text"], pg["kb"], pg.get("mode"), use, page=i)
    elif data in ("pf:r", "sys:status"): show_portfolio(use)
    elif data == "rs:release":
        try:
            result = release_protected_reserve()
            show(result + "\n\n" + holdings_text(), inline([[ ("🔄 Refresh Holdings", "pf:r")], [("⚙️ System", "sys:panel")]]), None, use)
        except Exception as e:
            show(f"❌ Could not release protected reserve: {str(e)[:160]}", inline([[ ("💼 Holdings", "pf:r")]]), None, use)
    elif data == "rs:lock":
        result = lock_protected_reserve()
        show(result + "\n\n" + holdings_text(), inline([[("🔓 Release reserve", "rs:release"), ("🔄 Refresh", "pf:r")], [("⚙️ System", "sys:panel")]]), None, use)
    elif data == "sys:panel": system_panel(use)
    elif data == "sys:pause": handle_command("/pause")
    elif data == "sys:resume": handle_command("/resume")
    elif data == "sys:stats": handle_command("/stats")
    elif data == "sys:break": handle_command("/break")
    elif data == "sys:audit": handle_command("/audit")
    elif data == "sys:backup": handle_command("/backup")
    elif data == "sys:health": handle_command("/health")
    elif data == "sys:fixai": handle_command("/fixai")
    elif data == "sys:doctor": handle_command("/doctor")
    elif data == "sys:gates": handle_command("/gates")
    elif data == "sys:chat": handle_command("/chat")
    elif data.startswith("analyze:"):
        base = data.split(":", 1)[1].upper()
        sym = f"{base}/USDT"
        momo = next((r for r in (STATE.get("momentum") or []) if r["sym"] == sym), None)
        if momo: body=analyze_coin_momentum(momo)
        elif sym in exchange.markets: body=analyze_coin(sym)
        else: body="Coin market is unavailable."
        qrow=(_qual_load().get(sym) or {})
        qkb=[[ ("⭐ Mark BUY for execution",f"qb:{base}") ]] if qrow.get("status")=="BUY" else []
        qkb += [[ ("💼 Holdings", "pf:r") ]]
        show(body + (f"\n\nSix-stage status: {qrow.get('status','NOT QUALIFIED')} · {qrow.get('reason','Stages 1–5 and 30-minute Paper Mode are required.') }"), inline(qkb), None, use)
    elif data.startswith("qb:"):
        base=data[3:].upper(); ok,msg=mark_qualified_buy(f"{base}/USDT")
        show(("✅ " if ok else "⛔ ")+msg,inline([[ ("🔬 Coin Analysis",f"analyze:{base}"),("💼 Holdings","pf:r") ]]),None,use)
    elif data == "moms": show(momentum_text(), momentum_kb(), None, use)
    elif data == "chat:new": clear_chat()
    elif data == "al:clear":
        kv_set("alert_ring", "[]")
        if mid: tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(mid), "text": "🔔 ALERTS\nCleared.", "reply_markup": alert_kb()}, quiet=True)

def _bg(fn, *a):
    t = threading.Thread(target=fn, args=a, daemon=True); t.start(); return t

def _slow_note(what, t0):
    d = time.time() - t0
    if d >= 4.0: log(f"SLOW {what}: {d:.1f}s")

def _run_cmd_bg(text, mid=None, request_gen=None):
    _t0 = time.time(); _L.ctx = "out"; w = None
    try:
        request_gen = STATE.get("cancel_gen", 0) if request_gen is None else request_gen
        if request_gen != STATE.get("cancel_gen", 0): return  # superseded before its worker started
        _L.gen = request_gen
        low = text.strip().lower(); is_cmd = low.startswith("/") or low in BUTTONS or low in ("next", "prev")
        if mid:
            _bg(tg_api, "deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid)}, True)   # the typed command vanishes at once (in parallel)
        full = BUTTONS.get(low, low); cmd = full.partition(" ")[0]
        if cmd in ("/exit", "/menu") and is_cmd:
            exit_all(); return
        if STATE.get("chat_mode") and ((is_cmd and cmd != "/chat") or (not is_cmd and parse_trade_text(low))):
            chat_notice(); return      # AI room accepts chat text only; all trading/system commands stay locked until exit
        if SINGLE_SCREEN and STATE.get("view") == "inbox" and not STATE.get("chat_mode"): STATE["view"] = "out"
        bare_coin = (not is_cmd) and (not STATE.get("chat_mode")) and 2 <= len(low) <= 10 and low.isalnum()
        qi = None if (is_cmd or STATE.get("chat_mode")) else market_intent(low)
        if qi and qi[0] != "help": w = work_begin("Scanning Bitget: " + _Q_LABEL[qi[0]].lower())
        elif qi: pass
        elif (is_cmd and (cmd not in FAST_CMDS or (cmd == "/sell" and full.partition(" ")[2].strip()))) or bare_coin:
            w = work_begin(WORK_LABELS.get(cmd) or (f"Looking up {low.upper()}" if bare_coin else cmd[1:].capitalize()))
        handle_command(text)
    except Exception as e:
        log(f"bg cmd err: {e}")
        try: show(f"⚠️ That command failed: {str(e)[:160]}\nMenu and Exit still work.", nav_kb())
        except Exception as _e: _swallow(_e)
    finally:
        try: work_end(w)
        except Exception as e: log(f"work end err: {e}")
        _L.ctx = None
        _slow_note("command " + text[:24], _t0)
        if time.time() - STATE.get("kb_chk", 0) >= 30:        # the bottom keyboard is permanent: bring its carrier back if it was removed (in the background, never delays the next answer)
            STATE["kb_chk"] = time.time()
            _bg(restore_layers)

def _run_cb_bg(data, mid, cbid=None, request_gen=None):
    if cbid: _bg(tg_api, "answerCallbackQuery", {"callback_query_id": cbid}, True)
    request_gen = STATE.get("cancel_gen", 0) if request_gen is None else request_gen
    if request_gen != STATE.get("cancel_gen", 0): return  # stale button press cannot overwrite a newer screen
    _L.ctx = "out"; _L.gen = request_gen
    _t0 = time.time()
    try: handle_callback(data, mid)
    except Exception as e:
        log(f"bg cb err: {e}")
        try: show(f"⚠️ That button failed: {str(e)[:160]}\nMenu and Exit still work.", nav_kb())
        except Exception as _e: _swallow(_e)
    finally: _L.ctx = None; _slow_note("button " + str(data)[:24], _t0)

def _telegram_sender_allowed(sender_id):
    # In private chats, TG_CHAT_ID itself identifies the owner. In groups, require TG_USER_ID.
    if TG_USER_ID: return str(sender_id or "") == TG_USER_ID
    return not TG_CHAT_ID.startswith("-")

def listen_telegram():
    last = None
    if not TG_TOKEN or not TG_CHAT_ID:
        log("Telegram listener disabled: missing keys.")
        return
    while True:
        STATE["hb_tg"] = time.time()
        try:
            params = {"timeout": 30}
            if last is not None: params["offset"] = last + 1
            response = requests.get(f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates", params=params, timeout=35)
            try: r = response.json()
            except Exception: r = {}
            if response.status_code == 409:
                log("TG 409: another instance is polling this bot token - stop the old bot/workflow!"); time.sleep(10); continue
            if not response.ok or not r.get("ok"): time.sleep(5); continue
            for upd in r.get("result", []):
                last = upd["update_id"]
                cb = upd.get("callback_query")
                _note_mid(((cb or {}).get("message") or upd.get("message") or {}).get("message_id"))
                if cb:
                    cb_message = cb.get("message") or {}
                    chat_id = str(cb_message.get("chat", {}).get("id", ""))
                    sender_id = str((cb.get("from") or {}).get("id", ""))
                    if chat_id == TG_CHAT_ID and _telegram_sender_allowed(sender_id):
                        # Acknowledge the tap before starting exchange/AI work so Telegram does not leave the button spinning.
                        _bg(tg_api, "answerCallbackQuery", {"callback_query_id": cb["id"]}, True)
                        request_gen = _new_ui_generation()
                        log(f"Telegram button received: {str(cb.get('data', ''))[:48]}")
                        threading.Thread(target=_run_cb_bg, args=(cb.get("data", ""), cb_message.get("message_id"), None, request_gen), daemon=True).start()
                    continue
                m = upd.get("message") or {}
                if str(m.get("chat", {}).get("id", "")) != TG_CHAT_ID: continue
                if not _telegram_sender_allowed((m.get("from") or {}).get("id")): continue
                if m.get("text"):
                    request_gen = _new_ui_generation()
                    threading.Thread(target=_run_cmd_bg, args=(m["text"], m.get("message_id"), request_gen), daemon=True).start()
        except Exception as e:
            log(f"TG Listener ERR: {_redact_secrets(e)}"); time.sleep(5)

def analyze_coin(sym):
    try: t = exchange.fetch_ticker(sym)
    except Exception as e: return f"❌ {sym}: {str(e)[:100]}"
    ok, fails, rsi = gate_check(sym, t)
    bot_verdict = "✅ PASS" if ok else "🚫 BLOCKED"
    bot_reason = "All rules passed" if ok else "; ".join(fails)
    ai_verdict = "Not called (Bot blocked)"; ai_reason = "Bot rules failed"
    if ok and GROQ_KEY:
        dec, ai_reason = ask_ai(sym, t['percentage'], t['quoteVolume'], rsi, t)
        ai_verdict = f"{'✅ BUY' if dec=='BUY' else '⛔ SKIP'}"
    joint = "🚫 NO TRADE"
    if ok and ai_verdict == "✅ BUY": joint = "🏆 JOINT BUY"
    elif ok and ai_verdict == "⛔ SKIP": joint = "⚠️ BOT PASS, AI SKIP"
    return (f"🔍 {sym} — PULLBACK ANALYSIS\n━━━━━━━━━━━━━━━━━\n"
            f"🤖 Bot: {bot_verdict}\n   {bot_reason}\n"
            f"🧠 AI: {ai_verdict}\n   {ai_reason}\n"
            f"🏆 Verdict: {joint}\n━━━━━━━━━━━━━━━━━\n"
            f"Price ${t.get('last', 0):.6g} | 24h {t.get('percentage', 0):+.1f}% | RSI {rsi if rsi is not None else 'N/A'}")

# ---------------- BACKGROUND SCAN CYCLE ----------------
def _scan_cycle_bg():
    """Run discovery stages independently; one strategy exception cannot suppress later discovery."""
    _L.ctx = "scan"
    started = time.time()
    STATE.update(scan_running=True, scan_started=started, scan_heartbeat=started, scan_stage="starting")
    run_id = None
    try:
        try:
            c = conn(True)
            cur = c.execute("INSERT INTO scanner_runs(started_at,status,stage) VALUES(?,?,?)",
                            (int(started), "RUNNING", "starting"))
            run_id = cur.lastrowid; c.commit(); c.close()
        except Exception as e: log(f"scanner run ledger unavailable: {str(e)[:80]}")
        stages = [
            ("btc_refresh", btc_ok),
            ("market_regime", update_market_regime),
            ("pullback_discovery", scan_and_buy),
            ("momentum_discovery", momentum_scan),
            ("momentum_execution", scan_and_buy_momentum),
            ("other_strategy_discovery", scan_new_strategies)
        ]
        errors = []; successes = 0
        for name, fn in stages:
            STATE.update(scan_stage=name, scan_heartbeat=time.time())
            try:
                fn(); successes += 1
            except Exception as e:
                errors.append(f"{name}: {str(e)[:160]}")
                log(f"scan stage {name} failed: {str(e)[:120]}")
                note_error("scan_" + name, e)
            finally:
                STATE["scan_heartbeat"] = time.time()
        STATE["scan_last_error"] = "; ".join(errors)[:800]
        STATE["scan_health"] = "OK" if not errors else "PARTIAL" if successes else "FAILED"
        if successes: STATE["scan_last_success"] = time.time()
        if run_id:
            c = conn(True)
            c.execute("UPDATE scanner_runs SET finished_at=?,status=?,stage=?,error=? WHERE id=?",
                      (int(time.time()), "OK" if not errors else "PARTIAL", "finished",
                       STATE["scan_last_error"], run_id))
            c.commit(); c.close()
    except Exception as e:
        log(f"scan cycle fatal error: {e}"); note_error("scan_cycle", e)
        if run_id:
            try:
                c=conn(True); c.execute("UPDATE scanner_runs SET finished_at=?,status='FAILED',error=? WHERE id=?",
                    (int(time.time()),str(e)[:800],run_id)); c.commit(); c.close()
            except Exception as _e: _swallow(_e)
    finally:
        STATE.update(scan_running=False, scan_finished=time.time(), scan_heartbeat=time.time(), scan_stage="idle")
        _L.ctx = None
        if STATE.get("scan_continuous", True):
            time.sleep(SCAN_SECONDS)
            if not STATE.get("scan_running"):
                STATE["scan_running"] = True; STATE["scan_started"] = time.time()
                threading.Thread(target=_scan_cycle_bg, daemon=True).start()

# ---------------- NEW TOKENS (their own rules) ----------------
# Every minute the bot compares Bitget's spot USDT list with the list it already knew. New tokens get informational alerts; if you
# switch auto-buy on, may be bought under its OWN rules (settings: SETTING > New Tokens). These rules do not use RSI or history (a new token has none);
# they use liquidity, spread, how far the price already ran, a short wait after listing, small size and a wider stop.
NEW_NOTIFY = os.getenv("NEW_NOTIFY", "1") == "1"
NEW_AUTO_BUY = os.getenv("NEW_AUTO_BUY", "1").strip().lower() not in ("0", "false", "no", "off")  # ON by default; all new-token safety gates still apply
NEW_BUY_USDT = _efloat("NEW_BUY_USDT", "5")
NEW_MAX_PER_DAY = _eint("NEW_MAX_PER_DAY", "2")
NEW_MAX_OPEN = _eint("NEW_MAX_OPEN", "2")
NEW_STOP_PCT = _efloat("NEW_STOP_PCT", "8")
NEW_TRAIL_PCT = _efloat("NEW_TRAIL_PCT", "8")
NEW_MIN_RR = max(1.0, _efloat("NEW_MIN_RR", "1.5"))  # minimum planned reward relative to initial stop risk
NEW_MIN_VOLUME = _efloat("NEW_MIN_VOLUME", "300000")
NEW_MAX_SPREAD_PCT = _efloat("NEW_MAX_SPREAD_PCT", "1.5")
NEW_WAIT_MIN = _eint("NEW_WAIT_MIN", "5")
NEW_MAX_RUNUP_PCT = _efloat("NEW_MAX_RUNUP_PCT", "25")
NEW_MAX_AGE_H = _eint("NEW_MAX_AGE_H", "6")
NEW_POLL_SECONDS = _eint("NEW_POLL_SECONDS", "60")

def _nt_load():
    try: return json.loads(kv_get("newtok", "{}") or "{}")
    except Exception: return {}

def _nt_save(d):
    cut = time.time() - 14 * 86400
    kv_set("newtok", json.dumps({k: v for k, v in d.items() if v.get("t", 0) >= cut}))

def _nt_amounts(): return [round(NEW_BUY_USDT * m, 2) for m in (1, 2, 4)]

def _nt_kb(base):
    a = _nt_amounts()
    return inline([[("🔍 Check", f"sq:{base}"), ("📋 Menu", "m:main")]])

def _nt_rules_line():
    return (f"Rules: auto-buy {'ON' if NEW_AUTO_BUY else 'OFF'} · risk/reward ≥1:{NEW_MIN_RR:g} · stop {NEW_STOP_PCT:g}% · trail {NEW_TRAIL_PCT:g}%")

def newtok_gate(base, x, d):
    """Reasons a new token is not auto-bought yet (empty list = go)."""
    sym = f"{base}/USDT"; f = []; now = time.time()
    if not market_is_active_spot_usdt(sym): f.append("not confirmed as an active spot USDT market")
    if is_untradable(sym): f.append("API can't trade it")
    if any(p["symbol"] == sym for p in get_positions()): f.append("already held")
    age = now - d.get("t", now)
    if age < NEW_WAIT_MIN * 60: f.append(f"waiting {int(NEW_WAIT_MIN - age / 60) + 1} more min after listing")
    vol = float(x.get("quoteVolume") or 0)
    if vol < NEW_MIN_VOLUME: f.append(f"24h volume ${vol:,.0f} below ${NEW_MIN_VOLUME:,.0f}")
    bid, ask = x.get("bid"), x.get("ask")
    if not bid or not ask or float(bid) <= 0 or float(ask) < float(bid): f.append("no valid bid/ask")
    elif (float(ask) - float(bid)) / float(ask) * 100 > NEW_MAX_SPREAD_PCT: f.append(f"spread above {NEW_MAX_SPREAD_PCT:g}%")
    p0, last = float(d.get("p0") or 0), float(x.get("last") or 0)
    if p0 > 0 and last > 0 and (last / p0 - 1) * 100 > NEW_MAX_RUNUP_PCT: f.append(f"already +{(last / p0 - 1) * 100:.0f}% since listing (limit {NEW_MAX_RUNUP_PCT:g}%)")
    try: done = int(kv_get(f"newbuy:{today()}", 0) or 0)
    except Exception: done = 0
    if done >= NEW_MAX_PER_DAY: f.append(f"daily limit {NEW_MAX_PER_DAY} reached")
    if sum(1 for p in get_positions() if p.get("kind") == "new") >= NEW_MAX_OPEN: f.append(f"{NEW_MAX_OPEN} new-token positions already open")
    if not trading_allowed(): f.append("trading paused / locked")
    return f

def open_new_token(sym, spend, auto=False):
    """Buy a new token under the new-token rules: own stop and trailing stop. Returns True when bought."""
    base = sym.split("/")[0]
    with EXEC_LOCK:
        if not trading_allowed(): raise ValueError("New-token BUY blocked: bot paused, circuit breaker tripped, daily loss limit reached, or risk valuation unavailable")
        bot_health, ai_health, _ = health_scores()
        if bot_health < ENTRY_HEALTH_FLOOR or (not auto and ai_health < ENTRY_HEALTH_FLOOR):
            raise ValueError(f"New-token BUY blocked by critical health gate: bot {bot_health}/100, AI {ai_health}/100; applicable health score must be at least {ENTRY_HEALTH_FLOOR}/100")
        if not market_is_active_spot_usdt(sym): raise ValueError(f"{sym} is not confirmed as an active Bitget spot USDT crypto market")
        held_positions = get_positions()
        if any(p["symbol"] == sym for p in held_positions): raise ValueError(f"{sym} is already held")
        if len(held_positions) >= MAX_OPEN_POSITIONS: raise ValueError(f"Maximum open positions reached ({MAX_OPEN_POSITIONS})")
        t = exchange.fetch_ticker(sym); price = float(t.get("last") or 0)
        if price <= 0: raise ValueError("live price unavailable")
        free = float((exchange.fetch_balance().get("free") or {}).get("USDT", 0) or 0)
        eq = equity()
        risk_cap = risk_position_budget(eq, free, NEW_STOP_PCT, INITIAL_ENTRY_RISK_PCT)
        if auto:
            spend = default_trade_budget(free, risk_cap, bot_reserve_room(free))
        else:
            # A manually entered new-token amount is a ceiling; risk limits and the protected 20% reserve apply.
            spend = math.floor(min(float(spend), free, risk_cap, manual_reserve_room(free)) * 100) / 100
        required_gross = MIN_TRADE_USDT if auto else MIN_ORDER_USDT
        if spend < required_gross: raise ValueError("not enough USDT after risk sizing and reserve allocation cap for the applicable order minimum")
        order = place_market_buy(sym, spend, minimum_gross=MIN_TRADE_USDT if auto else None, automatic_route="new_token" if auto else None)
        px, filled, base_fee = fill_info(order, sym, spend / price)
        qty = max(0.0, float(filled) - float(base_fee or 0))
        if qty <= 0: raise RuntimeError("exchange returned no filled quantity; position not recorded")
        entry_fee, fee_est = order_fee_usdt(order, sym, px, filled, with_meta=True)
        sl = px * (1 - NEW_STOP_PCT / 100)
        risk_distance = px - sl
        if risk_distance <= 0: raise RuntimeError("new-token stop distance is invalid")
        # Keep the configured minimum reward/risk after estimated round-trip fees and spread.
        live_bid = float(t.get("bid") or px); live_ask = float(t.get("ask") or px)
        spread_cost_pct = max(0.0, (live_ask - live_bid) / live_ask * 100.0) if live_ask > 0 else 0.0
        round_trip_cost_pct = 2.0 * _fee_rate(sym) * 100.0 + spread_cost_pct
        stop_pct_actual = risk_distance / px * 100.0
        net_risk_pct = stop_pct_actual + round_trip_cost_pct
        gross_target_pct = NEW_MIN_RR * net_risk_pct + round_trip_cost_pct
        tp1 = px * (1.0 + gross_target_pct / 100.0)
        add_position(sym, px, qty, sl, tp1_price=tp1, trail_pct=NEW_TRAIL_PCT, kind="new", entry_fee_usdt=entry_fee, entry_fee_estimated=fee_est)
        stop_ok = False
        try: stop_ok = bool(ensure_stop(next((p for p in get_positions() if p["symbol"] == sym), None)))
        except Exception as e: log(f"new-token stop {sym}: {e}")
        if auto:
            try: kv_set(f"newbuy:{today()}", int(kv_get(f"newbuy:{today()}", 0) or 0) + 1)
            except Exception as _e: _swallow(_e)
    send_alert(f"🆕🟢 NEW-TOKEN BUY{' (auto)' if auto else ''}: {sym}\nSpent ${_spent(order, spend):.2f} (fee included) @ {px:.8g}\nStop {sl:.8g} (-{NEW_STOP_PCT:g}%) {'✅ verified' if stop_ok else '⚠️ verification pending'} · bot-managed trail {NEW_TRAIL_PCT:g}% (hard stop remains exchange-side)", layer="alert")
    return True

def _nt_reload_markets():
    for ctx in (None, "out"):
        old = getattr(_L, "ctx", None); _L.ctx = ctx
        try: exchange.load_markets(True)
        except Exception as e: log(f"new-token market reload: {str(e)[:80]}")
        finally: _L.ctx = old

def newtok_poll():
    tk = exchange.fetch_tickers(); cur = {}
    for sym, x in tk.items():
        base = sym.split("/")[0]
        if (sym.endswith("/USDT") and ":" not in sym and x.get("last") and base not in STABLES and base not in EXCLUDE_COINS and not is_stock_token(base) and not re.search(r"\d+[LS]$", base)):
            cur[base] = x
    raw = kv_get("newtok_known")
    if raw is None:                                   # first run: everything listed today is old news
        kv_set("newtok_known", json.dumps(sorted(cur))); return "seeded"
    try: known = set(json.loads(raw))
    except Exception: known = set(cur)
    fresh = [b for b in cur if b not in known]
    data = _nt_load(); now = time.time()
    if fresh:
        kv_set("newtok_known", json.dumps(sorted(known | set(fresh)))); _nt_reload_markets()
        for b in fresh: data[b] = {"t": now, "p0": float(cur[b]["last"]), "alert": 0}
    for b, d in list(data.items()):
        x = cur.get(b)
        if not x: continue
        if not d.get("alert") and NEW_NOTIFY:
            d["alert"] = 1
            vol = float(x.get("quoteVolume") or 0); bid, ask = x.get("bid"), x.get("ask")
            sp = f"{(float(ask) - float(bid)) / float(ask) * 100:.2f}%" if bid and ask and float(ask) > 0 else "n/a"
            send_alert(f"🆕 NEW TOKEN LISTED: {b}/USDT\nPrice {float(x['last']):.8g} · 24h volume ${vol:,.0f} · spread {sp}\nNo RSI or history yet. High risk, prices move fast.\n{_nt_rules_line()}", _nt_kb(b), layer="alert")
        if NEW_AUTO_BUY and not d.get("bought") and now - d.get("t", now) <= NEW_MAX_AGE_H * 3600:
            fails = newtok_gate(b, x, d); d["skip"] = "; ".join(fails)[:160]
            if not fails:
                d["bought"] = 1
                if not gate_auto("new", f"{b}/USDT", f"Price {float(x['last']):.8g} · 24h volume ${float(x.get('quoteVolume') or 0):,.0f}"): continue
                try: open_new_token(f"{b}/USDT", NEW_BUY_USDT, auto=True)
                except UntradableError as e: send_alert(f"🚫 NEW TOKEN SKIPPED {b}/USDT: {e}", layer="alert")
                except Exception as e: send_alert(f"❌ NEW-TOKEN AUTO-BUY FAILED {b}/USDT: {str(e)[:160]}", layer="alert")
    _nt_save(data); return f"{len(fresh)} new"

def _newtok_loop():
    time.sleep(20)
    while True:
        try: newtok_poll()
        except Exception as e: log(f"new-token watch: {str(e)[:120]}")
        time.sleep(max(20, NEW_POLL_SECONDS))

def newtok_text():
    d = _nt_load(); now = time.time()
    rows = sorted(d.items(), key=lambda kv: -kv[1].get("t", 0))[:6]
    L = ["🆕 NEW LISTINGS", "━━━━━━━━━━", _nt_rules_line(), ""]
    if not rows: L.append("No new token seen since the bot started watching. It checks Bitget every minute and alerts you here.")
    for b, x in rows:
        try: px = float(exchange.fetch_ticker(f"{b}/USDT")["last"]); chg = f"{(px / x['p0'] - 1) * 100:+.0f}% since seen" if x.get("p0") else ""
        except Exception: chg = "price n/a"
        age = (now - x["t"]) / 3600
        L += [f"{b} · seen {age:.1f}h ago · {chg}", f"   {'bought' if x.get('bought') else (x.get('skip') or 'watching')[:70]}"]
    return "\n".join(L)

def newtok_screen(mid=None):
    d = _nt_load(); rows = sorted(d.items(), key=lambda kv: -kv[1].get("t", 0))[:3]
    kb = [[(b, f"sq:{b}") for b, _ in rows]] if rows else []
    kb.append([("⚙️ New-token rules", "cg:newtok"), ("🌐 Market", "m:market")])
    show(newtok_text(), inline(kb), None, mid)

ROTATION_REVIEW_INTERVAL_SECONDS = 8 * 60 * 60

def auto_rotation_review_pass(force=False):
    """Eight-hour eligibility review only. It never sells or buys; execution stays locked until integrated tests pass."""
    now = time.time()
    last = float(kv_get("auto_rotation_review_at", 0) or 0)
    if not force and now - last < ROTATION_REVIEW_INTERVAL_SECONDS: return []
    kv_set("auto_rotation_review_at", now)
    positions = get_positions()
    held_symbols = {p.get("symbol") for p in positions if p.get("symbol")}
    qualification = _qual_load()
    replacements = []
    for sym, row in qualification.items():
        try:
            base = str(sym).split("/")[0].upper()
            if base == "BGB" or base in STABLES or sym in held_symbols: continue
            if row.get("status") != "BUY" or not bool(row.get("strong")): continue
            ready, reason = qualification_gate(sym, "rotation-review")
            if not ready: continue
            fresh = qualification_stages(sym, force=True)
            if not fresh.get("passed") or not fresh.get("strong"): continue
            replacements.append((sym, float(row.get("net_pct") or 0), float(row.get("rr") or 0)))
        except Exception as e:
            log(f"rotation candidate {sym}: {str(e)[:100]}")
    replacements.sort(key=lambda x: (x[1], x[2]), reverse=True)
    if not replacements: return []
    replacement, score, rr = replacements[0]
    eligible = []
    for pos in positions:
        sym = str(pos.get("symbol") or "")
        base = sym.split("/")[0].upper()
        kind = str(pos.get("kind") or "pullback").lower()
        if not sym or base == "BGB" or base in STABLES or kind in ("manual", "adopted"): continue
        try:
            timing = entry_timing(sym, None, force=True)
            if any(timing.get(k) is None for k in ("price", "rsi", "ma5", "ma10", "change24")): continue
            held_verdict = str(coin_verdict(timing, timing.get("change24"))[0]).upper()
            if held_verdict in ("BUY", "STRONG BUY"): continue
            reason = f"{sym} deteriorated to {held_verdict}; replacement {replacement} passed six stages and STRONG qualification"
            c = conn(True)
            c.execute("""INSERT INTO rotation_reviews(reviewed_at,held_symbol,held_verdict,
                         replacement_symbol,replacement_score,status,reason)
                         VALUES(?,?,?,?,?,'READY_REVIEW',?)""",
                      (int(now), sym, held_verdict, replacement, score, reason))
            c.commit(); c.close()
            eligible.append((sym, replacement, held_verdict))
            send_alert(f"🔄 8-HOUR ROTATION CANDIDATE: {sym} → {replacement}\nHeld verdict: {held_verdict} · replacement: STRONG BUY (six-stage qualification revalidated).\nNo order submitted: rotation execution remains locked until the complete integrated test suite passes and is reviewed.", layer="alert")
        except Exception as e:
            log(f"rotation review {sym}: {str(e)[:120]}")
    return eligible

def _rotation_set_status(review_id, status, reason=None):
    c = conn(True)
    try:
        if reason is None:
            c.execute("UPDATE rotation_reviews SET status=? WHERE id=?", (status, int(review_id)))
        else:
            c.execute("UPDATE rotation_reviews SET status=?, reason=? WHERE id=?",
                      (status, str(reason)[:500], int(review_id)))
        c.commit()
    finally:
        c.close()


def _rotation_buy_replacement(sym):
    """Open the replacement with normal risk, reserve, qualification and protective-stop controls."""
    ready, reason = qualification_gate(sym, "rotation-execution")
    if not ready:
        raise RuntimeError(f"replacement six-stage BUY verdict is no longer valid: {reason}")
    fresh = qualification_stages(sym, force=True)
    if not fresh.get("passed") or not fresh.get("strong"):
        raise RuntimeError("replacement no longer qualifies as STRONG BUY on fresh six-stage data")
    price = float(fresh.get("price") or 0)
    raw_stop = float(fresh.get("stop") or 0)
    if price <= 0 or raw_stop <= 0 or raw_stop >= price:
        raise RuntimeError("replacement price/stop data is invalid")
    stop = min(raw_stop, price * (1 - DCA_MIN_STOP_PCT / 100.0))
    stop_pct = (price - stop) / price * 100.0
    if not math.isfinite(stop_pct) or not (0 < stop_pct <= 8.0):
        raise RuntimeError(f"replacement stop distance {stop_pct:.2f}% is outside the approved 0-8% range")
    automatic_buy_guard(sym, "rotation")
    with EXEC_LOCK:
        ready, reason = qualification_gate(sym, "rotation-final")
        if not ready:
            raise RuntimeError(f"replacement qualification expired before order: {reason}")
        fresh = qualification_stages(sym, force=True)
        if not fresh.get("passed") or not fresh.get("strong"):
            raise RuntimeError("replacement lost STRONG BUY qualification before order")
        price = float(fresh.get("price") or 0)
        raw_stop = float(fresh.get("stop") or 0)
        if price <= 0 or raw_stop <= 0 or raw_stop >= price:
            raise RuntimeError("replacement final price/stop data is invalid")
        stop = min(raw_stop, price * (1 - DCA_MIN_STOP_PCT / 100.0))
        stop_pct = (price - stop) / price * 100.0
        bal = exchange.fetch_balance() or {}
        free = float((bal.get("free") or {}).get("USDT", 0) or 0)
        budget = risk_position_budget(equity(), free, stop_pct, INITIAL_ENTRY_RISK_PCT)
        spend = default_trade_budget(free, budget, bot_reserve_room(free))
        if spend < MIN_TRADE_USDT:
            raise RuntimeError("rotation replacement blocked: risk, reserve or fee-inclusive $5 minimum leaves insufficient allocation")
        order = place_market_buy(sym, spend, minimum_gross=MIN_TRADE_USDT, automatic_route="rotation")
        px, filled, base_fee = fill_info(order, sym, spend / price)
        qty = max(0.0, float(filled) - float(base_fee or 0))
        if px <= 0 or qty <= 0:
            raise RuntimeError("replacement order submitted but fill/quantity could not be verified; reconcile exchange before retry")
        entry_fee, fee_est = order_fee_usdt(order, sym, px, filled, with_meta=True)
        live_stop = px * (1 - stop_pct / 100.0)
        add_position(sym, px, qty, live_stop, trail_pct=TRAIL_PCT, kind="rotation",
                     entry_fee_usdt=entry_fee, entry_fee_estimated=fee_est)
        pos = next((p for p in get_positions() if p.get("symbol") == sym), None)
        stop_ok = bool(pos and ensure_stop(pos))
        if not stop_ok:
            if not PAPER["on"]:
                STATE["live_stop_gate"] = True
            send_alert(f"🚨 ROTATION BUY {sym} filled, but its exchange stop is NOT verified. New automatic buys are locked; check Bitget immediately.", layer="alert")
            raise RuntimeError("replacement filled but protective exchange stop is not verified")
        send_alert(f"🔄 ROTATION BUY: {sym}\nSpent {_spent(order, spend):.2f} USDT (fee included) @ {px:.8g}\nStop {live_stop:.8g} verified; trail {TRAIL_PCT:g}%.", layer="alert")
        return True


def auto_rotation_execute_pass():
    """Execute one reviewed rotation at a time; uncertain order legs are never blindly repeated."""
    if not trading_allowed():
        return
    with EXEC_LOCK:
        c = conn(True)
        try:
            # An unresolved exchange leg freezes the entire rotation queue, not just its own row.
            # A restart during submission is ambiguous; quarantine it and require manual reconciliation.
            stale = c.execute("""SELECT id,status FROM rotation_reviews
                                 WHERE status IN ('SELLING','BUY_SUBMITTING')""").fetchall()
            for pending in stale:
                c.execute("UPDATE rotation_reviews SET status='ORDER_UNCERTAIN', reason=? WHERE id=?",
                          ("Process stopped during an exchange order; all rotation execution is paused until Bitget order history and wallet are reconciled.", int(pending["id"])))
            if stale:
                c.commit()
                send_alert("🚨 ROTATION QUEUE PAUSED: an exchange order was interrupted. Reconcile Bitget orders and wallet before any further rotation.", layer="alert")
                return
            unresolved = c.execute("""SELECT id,status FROM rotation_reviews
                                      WHERE status IN ('ORDER_UNCERTAIN','SELL_UNCERTAIN','SELL_PARTIAL',
                                                       'SELL_UNCONFIRMED','BUY_UNCERTAIN',
                                                       'BUY_BLOCKED_OLD_POSITION_OPEN')
                                      ORDER BY reviewed_at,id LIMIT 1""").fetchone()
            if unresolved:
                log(f"rotation queue paused by unresolved review {unresolved['id']} ({unresolved['status']})")
                return
            row = c.execute("""SELECT * FROM rotation_reviews
                               WHERE status IN ('READY_REVIEW','SELL_COMPLETE_BUY_PENDING')
                               ORDER BY reviewed_at,id LIMIT 1""").fetchone()
            if not row:
                return
            item = dict(row)
        finally:
            c.close()

        review_id = int(item["id"])
        held_sym = str(item.get("held_symbol") or "")
        replacement = str(item.get("replacement_symbol") or "")
        held_base = held_sym.split("/")[0].upper()
        new_base = replacement.split("/")[0].upper()
        if (not held_sym or not replacement or held_base in STABLES or held_base == "BGB"
                or new_base in STABLES or new_base == "BGB" or held_sym == replacement):
            _rotation_set_status(review_id, "SKIPPED_INVALID", "Invalid rotation pair or protected BGB/stablecoin")
            return

        if item["status"] == "READY_REVIEW":
            held = next((p for p in get_positions() if p.get("symbol") == held_sym), None)
            if not held or str(held.get("kind") or "pullback").lower() in ("manual", "adopted"):
                _rotation_set_status(review_id, "SKIPPED_NOT_BOT_MANAGED", "Held position is missing or owner-managed")
                return
            if any(p.get("symbol") == replacement for p in get_positions()):
                _rotation_set_status(review_id, "SKIPPED_REPLACEMENT_HELD", "Replacement is already held")
                return
            try:
                timing = entry_timing(held_sym, None, force=True)
                if not isinstance(timing, dict) or any(timing.get(k) is None for k in ("price", "rsi", "ma5", "ma10", "change24")):
                    _rotation_set_status(review_id, "SKIPPED_INCOMPLETE_DATA", "Held coin market data is missing or incomplete; no order was submitted")
                    return
                verdict = str(coin_verdict(timing, timing.get("change24"))[0] or "").upper()
                if verdict not in ("WATCH", "SELL", "STRONG SELL"):
                    _rotation_set_status(review_id, "SKIPPED_HELD_RECOVERED", f"Held coin no longer below BUY; current verdict {verdict or 'UNKNOWN'}")
                    return
                ready, why = qualification_gate(replacement, "rotation-pre-sell")
                fresh = qualification_stages(replacement, force=True)
                if not ready or not fresh.get("passed") or not fresh.get("strong"):
                    _rotation_set_status(review_id, "SKIPPED_REPLACEMENT_WEAK", "Replacement failed fresh STRONG BUY revalidation: " + str(why)[:250])
                    return
                if not trading_allowed() or STATE.get("live_stop_gate"):
                    _rotation_set_status(review_id, "SKIPPED_SAFETY_LOCK", "Trading permission or verified-stop safety lock changed")
                    return
            except Exception as e:
                _rotation_set_status(review_id, "SKIPPED_INCOMPLETE_DATA", "Pre-sell validation failed; no order was submitted: " + str(e)[:250])
                return
            _rotation_set_status(review_id, "SELLING", "Final checks passed; sell leg is being submitted")
            try:
                exit_position(held, float(timing["price"]), "AUTO ROTATION")
                still_held = next((p for p in get_positions() if p.get("symbol") == held_sym), None)
                if still_held:
                    status = "SELL_PARTIAL" if float(still_held.get("quantity") or 0) < float(held.get("quantity") or 0) else "SELL_UNCONFIRMED"
                    _rotation_set_status(review_id, status, "Sell did not fully close the old position; replacement was not bought. Verify the remaining quantity and stop.")
                    send_alert(f"⚠️ ROTATION HALTED: {held_sym} was not fully closed; {replacement} was NOT bought. Check the remaining position and exchange stop.", layer="alert")
                    return
                _rotation_set_status(review_id, "SELL_COMPLETE_BUY_PENDING", "Old position closed; replacement buy awaits final revalidation")
                item["status"] = "SELL_COMPLETE_BUY_PENDING"
            except Exception as e:
                _rotation_set_status(review_id, "SELL_UNCERTAIN", "Sell leg failed or could not be confirmed: " + str(e)[:350])
                send_alert(f"🚨 ROTATION SELL UNCERTAIN: {held_sym}; {replacement} was NOT bought. Reconcile Bitget before retrying.", layer="alert")
                return

        if item["status"] == "SELL_COMPLETE_BUY_PENDING":
            if any(p.get("symbol") == held_sym for p in get_positions()):
                _rotation_set_status(review_id, "BUY_BLOCKED_OLD_POSITION_OPEN", "Old position is still present; replacement buy blocked")
                return
            if any(p.get("symbol") == replacement for p in get_positions()):
                _rotation_set_status(review_id, "COMPLETED_ALREADY_HELD", "Replacement is already tracked; no duplicate buy sent")
                return
            _rotation_set_status(review_id, "BUY_SUBMITTING", "Replacement order submission started")
            try:
                _rotation_buy_replacement(replacement)
                _rotation_set_status(review_id, "COMPLETED", "Old position closed and replacement bought with verified protective stop")
            except Exception as e:
                _rotation_set_status(review_id, "BUY_UNCERTAIN", "Replacement buy failed or fill/stop could not be fully confirmed: " + str(e)[:350])
                send_alert(f"🚨 ROTATION BUY NOT CONFIRMED: {replacement}. Old holding {held_sym} is closed; no blind retry will occur. Reconcile Bitget and wallet before resuming.", layer="alert")


LONG_TERM_DATA_REFRESH_SECONDS = max(3600, _eint("LONG_TERM_DATA_REFRESH_SECONDS", str(6 * 3600)))

def _lt_source_health(symbol, source, ok, error=""):
    c = conn(True)
    try:
        if ok:
            c.execute("""INSERT INTO long_term_source_health(symbol,source,status,last_success,last_error,failures)
                         VALUES(?,?,'OK',?,'',0) ON CONFLICT(symbol,source) DO UPDATE SET
                         status='OK',last_success=excluded.last_success,last_error='',failures=0""",
                      (symbol, source, int(time.time())))
        else:
            err = str(error)[:300]
            status = "UNMAPPED" if ("not mapped" in err.lower() or "mapping missing" in err.lower()) else "ERROR"
            c.execute("""INSERT INTO long_term_source_health(symbol,source,status,last_error,failures)
                         VALUES(?,?,?,?,1) ON CONFLICT(symbol,source) DO UPDATE SET
                         status=excluded.status,last_error=excluded.last_error,failures=long_term_source_health.failures+1""",
                      (symbol, source, status, err))
        c.commit()
    finally: c.close()

def _lt_store_raw(symbol, source, fields, source_url, ttl_seconds=21600, verified=False):
    observed = int(time.time()); expiry = observed + int(ttl_seconds)
    c = conn(True)
    try:
        for field, value in fields.items():
            c.execute("""INSERT OR REPLACE INTO long_term_raw_data
                         (symbol,source,field,value_json,source_url,observed_at,expires_at,verified)
                         VALUES(?,?,?,?,?,?,?,?)""",
                      (symbol, source, str(field), json.dumps(value, ensure_ascii=False, default=str),
                       str(source_url)[:500], observed, expiry, int(bool(verified))))
        c.commit()
    finally: c.close()

def long_term_collect_public_data(symbol):
    """Collect public facts only; collection never assigns fundamental scores or authorises trades."""
    sym = str(symbol or "").upper().replace("-", "/").strip()
    if "/" not in sym: sym += "/USDT"
    c = conn(True)
    try:
        row = c.execute("SELECT * FROM long_term_coins WHERE symbol=?", (sym,)).fetchone()
        if not row: raise ValueError(f"{sym} is not marked in Long Term")
        meta = dict(row)
    finally: c.close()
    collected = []
    bitget_price = None
    # Bitget public market observations: market timing/liquidity, not fundamental potential.
    try:
        ticker = exchange.fetch_ticker(sym) or {}
        price = float(ticker.get("last") or 0)
        bitget_price = price
        volume = float(ticker.get("quoteVolume") or 0)
        if price <= 0 or volume <= 0: raise ValueError("Bitget price/24h volume missing")
        book = exchange.fetch_order_book(sym, limit=20) or {}
        bid = float((book.get("bids") or [[0]])[0][0] or 0)
        ask = float((book.get("asks") or [[0]])[0][0] or 0)
        if bid <= 0 or ask <= 0 or ask < bid: raise ValueError("Bitget order book unavailable or invalid")
        spread = (ask - bid) / ask * 100
        _lt_store_raw(sym, "Bitget", {"price_usdt": price, "quote_volume_24h_usdt": volume,
                     "best_bid": bid, "best_ask": ask, "spread_pct": spread},
                     "https://www.bitget.com/api-doc/common/market", ttl_seconds=300, verified=True)
        _lt_source_health(sym, "Bitget", True); collected.append("Bitget")
    except Exception as e:
        _lt_source_health(sym, "Bitget", False, e); log(f"Long Term Bitget data {sym}: {str(e)[:100]}")
    # CoinGecko free public API. An exact CoinGecko ID is required; ticker-only guesses are prohibited.
    cg_id = str(meta.get("coingecko_id") or "").strip()
    official_homepages = []
    if cg_id:
        try:
            if not cg_ready(): raise RuntimeError("CoinGecko rate-limit cooldown active")
            url = f"https://api.coingecko.com/api/v3/coins/{cg_id}"
            resp = requests.get(url, params={"localization":"false","tickers":"false","market_data":"true",
                "community_data":"true","developer_data":"true","sparkline":"false"}, timeout=15)
            if resp.status_code == 429: cg_hit(resp); raise RuntimeError("CoinGecko 429 rate limit")
            resp.raise_for_status(); data = resp.json()
            md = data.get("market_data") or {}; community = data.get("community_data") or {}; dev = data.get("developer_data") or {}
            fields = {
                "name": data.get("name"), "symbol": data.get("symbol"),
                "market_cap_usd": (md.get("market_cap") or {}).get("usd"),
                "total_volume_usd": (md.get("total_volume") or {}).get("usd"),
                "circulating_supply": md.get("circulating_supply"), "total_supply": md.get("total_supply"),
                "max_supply": md.get("max_supply"), "fully_diluted_valuation_usd": (md.get("fully_diluted_valuation") or {}).get("usd"),
                "twitter_followers": community.get("twitter_followers"), "reddit_subscribers": community.get("reddit_subscribers"),
                "github_stars": dev.get("stars"), "github_forks": dev.get("forks"),
                "commits_4_weeks": dev.get("commit_count_4_weeks"), "last_updated": data.get("last_updated"),
                "official_homepages": [x for x in ((data.get("links") or {}).get("homepage") or []) if x]
            }
            official_homepages = fields["official_homepages"]
            if str(fields["symbol"] or "").upper() != sym.split("/")[0]: raise ValueError("CoinGecko symbol does not match the marked asset")
            cg_price = float((md.get("current_price") or {}).get("usd") or 0)
            if bitget_price and cg_price and not (0.5 <= cg_price / bitget_price <= 2.0):
                raise ValueError("CoinGecko price conflicts materially with Bitget; source rejected")
            contract = str(meta.get("contract_address") or "").strip().lower()
            chain = str(meta.get("chain") or "").strip().lower()
            if contract:
                platforms = data.get("platforms") or {}
                mapped_contract = str(platforms.get(chain) or "").strip().lower()
                if not chain or not mapped_contract or mapped_contract != contract:
                    raise ValueError("CoinGecko chain/contract identity does not match the marked coin")
            _lt_store_raw(sym, "CoinGecko", fields, url, ttl_seconds=86400, verified=True)
            _lt_source_health(sym, "CoinGecko", True); collected.append("CoinGecko")
        except Exception as e:
            _lt_source_health(sym, "CoinGecko", False, e); log(f"Long Term CoinGecko {sym}: {str(e)[:100]}")
    else:
        _lt_source_health(sym, "CoinGecko", False, "Exact CoinGecko ID not mapped; ticker-only matching is not accepted")
    # DefiLlama public protocol endpoint; only an explicit slug is accepted.
    llama = str(meta.get("defillama_slug") or "").strip()
    if llama:
        try:
            url = f"https://api.llama.fi/protocol/{llama}"
            resp = requests.get(url, timeout=15); resp.raise_for_status(); data = resp.json()
            tvl = data.get("tvl") or []
            latest_tvl = tvl[-1] if tvl else {}
            if str(data.get("symbol") or "").upper() != sym.split("/")[0]:
                raise ValueError("DefiLlama protocol symbol does not match the marked asset")
            fields = {"name": data.get("name"), "symbol": data.get("symbol"), "category": data.get("category"),
                      "chains": data.get("chains"), "current_tvl_usd": latest_tvl.get("totalLiquidityUSD"),
                      "tvl_observed_at": latest_tvl.get("date"), "url": data.get("url")}
            _lt_store_raw(sym, "DefiLlama", fields, url, ttl_seconds=86400, verified=True)
            _lt_source_health(sym, "DefiLlama", True); collected.append("DefiLlama")
        except Exception as e:
            _lt_source_health(sym, "DefiLlama", False, e); log(f"Long Term DefiLlama {sym}: {str(e)[:100]}")
    else:
        _lt_source_health(sym, "DefiLlama", False, "DefiLlama protocol slug not mapped")
    # Public Blockscout instances provide contract-level supply/holder/transfer evidence on supported chains.
    contract = str(meta.get("contract_address") or "").strip()
    chain = str(meta.get("chain") or "").strip().lower()
    explorer_hosts = {
        "ethereum":"https://eth.blockscout.com", "eth":"https://eth.blockscout.com",
        "optimism":"https://optimism.blockscout.com", "arbitrum":"https://arbitrum.blockscout.com",
        "base":"https://base.blockscout.com", "polygon":"https://polygon.blockscout.com"
    }
    if contract and chain in explorer_hosts:
        try:
            url = explorer_hosts[chain] + f"/api/v2/tokens/{contract}"
            resp = requests.get(url, timeout=15); resp.raise_for_status(); data = resp.json()
            if str(data.get("address_hash") or "").lower() != contract.lower():
                raise ValueError("Blockscout contract address does not match the marked asset")
            if str(data.get("symbol") or "").upper() != sym.split("/")[0]:
                raise ValueError("Blockscout token symbol does not match the marked asset")
            fields = {"name": data.get("name"), "symbol": data.get("symbol"),
                      "contract_address": data.get("address_hash"), "decimals": data.get("decimals"),
                      "total_supply": data.get("total_supply"), "holders": data.get("holders"),
                      "transfers_count": data.get("transfers_count"), "exchange_rate_usd": data.get("exchange_rate")}
            _lt_store_raw(sym, "Blockscout", fields, url, ttl_seconds=86400, verified=True)
            _lt_source_health(sym, "Blockscout", True); collected.append("Blockscout")
        except Exception as e:
            _lt_source_health(sym, "Blockscout", False, e); log(f"Long Term Blockscout {sym}: {str(e)[:100]}")
    else:
        _lt_source_health(sym, "Blockscout", False,
                          "Contract/chain mapping missing or no free Blockscout adapter for this chain")
    # Official disclosures are accepted only from a homepage linked by the exact CoinGecko asset record.
    disclosure_url = str(meta.get("official_disclosure_url") or "").strip()
    if disclosure_url:
        try:
            if not disclosure_url.lower().startswith("https://"): raise ValueError("Official disclosure URL must use HTTPS")
            if not official_homepages:
                c = conn(True)
                try:
                    cached = c.execute("""SELECT value_json FROM long_term_raw_data
                        WHERE symbol=? AND source='CoinGecko' AND field='official_homepages' AND expires_at>?
                        ORDER BY observed_at DESC LIMIT 1""", (sym, int(time.time()))).fetchone()
                finally: c.close()
                if cached:
                    try: official_homepages = json.loads(cached["value_json"]) or []
                    except Exception: official_homepages = []
            host_match = re.search(r"^https://([^/]+)", disclosure_url, re.I)
            host = host_match.group(1).lower().split(":")[0] if host_match else ""
            official_hosts = set()
            for home in official_homepages:
                hm = re.search(r"^https?://([^/]+)", str(home), re.I)
                if hm: official_hosts.add(hm.group(1).lower().split(":")[0])
            if not host or not any(host == h or host.endswith("." + h) for h in official_hosts):
                raise ValueError("Disclosure host is not on the CoinGecko-listed official homepage")
            resp = requests.get(disclosure_url, headers={"User-Agent":"Mozilla/5.0"}, timeout=15)
            resp.raise_for_status()
            final_match = re.search(r"^https://([^/]+)", str(resp.url), re.I)
            final_host = final_match.group(1).lower().split(":")[0] if final_match else ""
            if not final_host or not any(final_host == h or final_host.endswith("." + h) for h in official_hosts):
                raise ValueError("Official disclosure redirected outside the verified project domain")
            ctype = str(resp.headers.get("Content-Type") or "").lower()
            if not any(x in ctype for x in ("text/html", "text/plain")):
                raise ValueError("Official disclosure is not an HTML/text page")
            page = resp.text[:500000]
            page = re.sub(r"(?is)<(script|style|noscript).*?>.*?</\1>", " ", page)
            page = html.unescape(re.sub(r"<[^>]+>", " ", page))
            page = re.sub(r"\s+", " ", page).strip()[:5000]
            if len(page) < 80: raise ValueError("Official disclosure page has insufficient readable text")
            _lt_store_raw(sym, "OfficialDisclosure", {"text": page, "url": resp.url},
                          resp.url, ttl_seconds=86400, verified=True)
            _lt_source_health(sym, "OfficialDisclosure", True); collected.append("OfficialDisclosure")
        except Exception as e:
            _lt_source_health(sym, "OfficialDisclosure", False, e)
            log(f"Long Term official disclosure {sym}: {str(e)[:100]}")
    else:
        _lt_source_health(sym, "OfficialDisclosure", False, "Official disclosure URL not mapped")
    # GitHub public API; only an explicit owner/repository mapping is accepted.
    repo = str(meta.get("github_repo") or "").strip()
    if repo:
        try:
            url = f"https://api.github.com/repos/{repo}"
            resp = requests.get(url, headers={"Accept":"application/vnd.github+json"}, timeout=15)
            resp.raise_for_status(); data = resp.json()
            commits_url = f"https://api.github.com/repos/{repo}/commits?per_page=1"
            cr = requests.get(commits_url, headers={"Accept":"application/vnd.github+json"}, timeout=15)
            cr.raise_for_status(); commits = cr.json() or []
            latest_commit = ((commits[0].get("commit") or {}).get("committer") or {}).get("date") if commits else None
            fields = {"full_name": data.get("full_name"), "description": data.get("description"),
                      "stars": data.get("stargazers_count"), "forks": data.get("forks_count"),
                      "open_issues": data.get("open_issues_count"), "archived": data.get("archived"),
                      "pushed_at": data.get("pushed_at"), "latest_commit_at": latest_commit}
            _lt_store_raw(sym, "GitHub", fields, url, ttl_seconds=86400, verified=True)
            _lt_source_health(sym, "GitHub", True); collected.append("GitHub")
        except Exception as e:
            _lt_source_health(sym, "GitHub", False, e); log(f"Long Term GitHub {sym}: {str(e)[:100]}")
    else:
        _lt_source_health(sym, "GitHub", False, "Official GitHub repository not mapped")
    if collected:
        try: long_term_ai_assess(sym)
        except Exception as e: log(f"Long Term AI assessment {sym}: {str(e)[:100]}")
    return collected

def long_term_ai_assess(symbol, force=False):
    """AI may score only source-backed fields; missing buyback/unlock evidence stays incomplete."""
    sym = str(symbol or "").upper().replace("-", "/").strip()
    if "/" not in sym: sym += "/USDT"
    now = int(time.time())
    if not (GROQ_KEY or GEMINI_KEY): return {"complete": False, "reason": "AI unavailable"}
    last = int(float(kv_get("lt_ai_at:" + sym, 0) or 0))
    if not force and now - last < 86400: return {"complete": False, "reason": "AI refresh interval not reached"}
    c = conn(True)
    try:
        rows = [dict(r) for r in c.execute(
            """SELECT * FROM long_term_raw_data WHERE symbol=? AND verified=1
               AND expires_at>? ORDER BY observed_at DESC""", (sym, now))]
    finally: c.close()
    if not rows: return {"complete": False, "reason": "No fresh verified source data"}
    catalog = {}
    for row in rows:
        ref = f'{row["source"]}:{row["field"]}'
        if ref not in catalog:
            try: value = json.loads(row.get("value_json") or "null")
            except Exception: value = None
            catalog[ref] = (row, value)
    evidence = [{"ref": ref, "source": row["source"], "field": row["field"],
                 "value": value, "source_url": row["source_url"]}
                for ref, (row, value) in catalog.items() if value is not None]
    if not evidence: return {"complete": False, "reason": "Verified sources contain no usable values"}
    prompt = (
        "You are a cautious fundamental-data analyst for a long-only spot crypto research system. "
        "Score five criteria independently from 0 to 20, but use null when the supplied data does not directly support a score. "
        "Never infer buyback/burn activity from a falling supply number; never infer completed unlocks without explicit unlock evidence. "
        "Never infer utility/adoption from social followers alone. Use only the supplied evidence catalogue. "
        "For every non-null score, cite one exact evidence_ref from the catalogue and include evidence_quote as an exact substring of that field value; do not invent sources, values, URLs or project facts. "
        "RSI and short-term price indicators are NOT fundamental potential criteria. "
        "Return ONLY JSON in this shape: {\"criteria\":{"
        "\"buyback_burn\":{\"score\":null,\"evidence_ref\":null,\"evidence_quote\":null,\"rationale\":\"\"},"
        "\"volume\":{\"score\":null,\"evidence_ref\":null,\"evidence_quote\":null,\"rationale\":\"\"},"
        "\"completed_unlock_cycle\":{\"score\":null,\"evidence_ref\":null,\"evidence_quote\":null,\"rationale\":\"\"},"
        "\"utility_adoption\":{\"score\":null,\"evidence_ref\":null,\"evidence_quote\":null,\"rationale\":\"\"},"
        "\"development_sustainability\":{\"score\":null,\"evidence_ref\":null,\"evidence_quote\":null,\"rationale\":\"\"}}}. "
        "Each evidence_ref must be exactly one catalogue ref; otherwise use null.\n"
        f"ASSET: {sym}\nEVIDENCE CATALOGUE: {json.dumps(evidence, ensure_ascii=False, default=str)[:12000]}"
    )
    answer = buy_ai(prompt, 30)
    result = _json_obj(answer)
    if not isinstance(result, dict) or not isinstance(result.get("criteria"), dict):
        _lt_source_health(sym, "AI", False, "AI response was not valid criterion JSON")
        raise ValueError("Long Term AI returned invalid structured evidence")
    allowed = {
        "buyback_burn": {"OfficialDisclosure"},
        "volume": {"Bitget", "CoinGecko"},
        "completed_unlock_cycle": {"OfficialDisclosure"},
        "utility_adoption": {"DefiLlama", "CoinGecko"},
        "development_sustainability": {"GitHub", "CoinGecko"}
    }
    stored = []
    for criterion in LONG_TERM_CRITERIA:
        item = result["criteria"].get(criterion) or {}
        score = item.get("score")
        ref = item.get("evidence_ref")
        if score is None or ref not in catalog: continue
        row, value = catalog[ref]
        if row["source"] not in allowed[criterion] or value is None: continue
        quote = str(item.get("evidence_quote") or "").strip()
        if not quote or quote not in str(value): continue
        try: score = float(score)
        except Exception: continue
        if not 0 <= score <= 20: continue
        rationale = str(item.get("rationale") or "").strip()[:500]
        evidence_text = f'{row["field"]} quote: {quote}' + (f'; AI rationale: {rationale}' if rationale else "")
        long_term_record_observation(sym, criterion, score, evidence_text, row["source"],
            observed_at=int(row["observed_at"]), verified=True,
            expires_at=int(row["expires_at"]), source_url=row["source_url"])
        stored.append(criterion)
    kv_set("lt_ai_at:" + sym, now)
    _lt_source_health(sym, "AI", True)
    return {"complete": len(stored) == len(LONG_TERM_CRITERIA), "stored": stored,
            "missing": [x for x in LONG_TERM_CRITERIA if x not in stored]}

def long_term_refresh_all():
    c = conn(True)
    try: rows = [r["symbol"] for r in c.execute("SELECT symbol FROM long_term_coins ORDER BY marked_at")]
    finally: c.close()
    results = {}
    for sym in rows:
        try: results[sym] = long_term_collect_public_data(sym)
        except Exception as e:
            results[sym] = []
            log(f"Long Term collector {sym}: {str(e)[:100]}")
        time.sleep(3)
    return results


# Experimental automatic paper strategy. These thresholds govern virtual simulation only.
LONG_TERM_PAPER_AUTO_ENABLED = str(os.getenv("LONG_TERM_PAPER_AUTO_ENABLED", "true")).lower() in ("1","true","yes","on")
LONG_TERM_PAPER_AUTO_INTERVAL = max(900, _eint("LONG_TERM_PAPER_AUTO_INTERVAL", "1800"))
LONG_TERM_PAPER_MIN_SCORE = min(100.0, max(0.0, _efloat("LONG_TERM_PAPER_MIN_SCORE", "80")))
LONG_TERM_PAPER_POSITION_PCT = min(50.0, max(1.0, _efloat("LONG_TERM_PAPER_POSITION_PCT", "20")))
LONG_TERM_PAPER_TAKE_PROFIT_PCT = max(1.0, _efloat("LONG_TERM_PAPER_TAKE_PROFIT_PCT", "15"))
LONG_TERM_PAPER_TRAIL_PCT = max(1.0, _efloat("LONG_TERM_PAPER_TRAIL_PCT", "8"))
LONG_TERM_PAPER_STOP_PCT = max(1.0, _efloat("LONG_TERM_PAPER_STOP_PCT", "12"))
LONG_TERM_PAPER_REENTRY_COOLDOWN = max(3600, _eint("LONG_TERM_PAPER_REENTRY_COOLDOWN", str(24*3600)))
LONG_TERM_PAPER_ENGINE_LOCK = threading.RLock()

def _long_term_paper_market_snapshot(symbol):
    """Fetch and persist verified daily candles; never infer missing history."""
    if not market_is_active_spot_usdt(symbol):
        raise ValueError("Market is not an active Bitget spot/USDT pair")
    candles = REAL.fetch_ohlcv(symbol, timeframe="1d", limit=100) or []
    now = int(time.time())
    valid = []
    for row in candles:
        if len(row) < 6: continue
        ts,o,h,l,c,v = row[:6]
        vals = [float(x) for x in (o,h,l,c,v)]
        if int(ts) > now*1000 or int(ts) < (now-120*86400)*1000: continue
        if any(not math.isfinite(x) for x in vals) or min(vals[:4]) <= 0 or vals[4] < 0: continue
        if vals[2] < max(vals[0],vals[1],vals[3]) or vals[3] > min(vals[0],vals[1],vals[2]): continue
        valid.append((int(ts)//1000,*vals))
    valid.sort(key=lambda x:x[0])
    # Require enough complete daily history for long-term context and indicator stability.
    if len(valid) < 60: raise RuntimeError("Fewer than 60 valid daily candles; paper entry/exit held")
    latest = valid[-1]
    if now-latest[0] > 36*3600: raise RuntimeError("Latest daily candle is stale")
    ticker=REAL.fetch_ticker(symbol) or {}
    stamp=ticker.get("timestamp")
    if stamp is None or now-float(stamp)/1000>120 or float(stamp)/1000>now+30:
        raise RuntimeError("Live ticker is missing or stale; automated paper action blocked")
    live_price=float(ticker.get("last") or 0)
    if not math.isfinite(live_price) or live_price<=0: raise RuntimeError("Live ticker price is invalid")
    cdb=conn(True)
    try:
        cdb.executemany("""INSERT OR REPLACE INTO long_term_paper_prices
            (symbol,candle_at,open,high,low,close,volume,observed_at) VALUES(?,?,?,?,?,?,?,?)""",
            [(symbol,*x,now) for x in valid])
        cdb.commit()
    finally: cdb.close()
    closes=[x[4] for x in valid]
    lows=[x[3] for x in valid]
    gains=[]; losses=[]
    for a,b in zip(closes[-15:-1],closes[-14:]):
        delta=b-a; gains.append(max(0.0,delta)); losses.append(max(0.0,-delta))
    avg_gain=sum(gains)/14; avg_loss=sum(losses)/14
    rsi=100.0 if avg_loss==0 else 100-(100/(1+avg_gain/avg_loss))
    ma5=sum(closes[-5:])/5; ma20=sum(closes[-20:])/20; ma50=sum(closes[-50:])/50
    low30=min(lows[-30:]); high90=max(x[2] for x in valid[-90:])
    return {"price":live_price,"daily_close":latest[4],"previous":closes[-2],"rsi":rsi,"ma5":ma5,"ma20":ma20,
            "ma50":ma50,"low30":low30,"high90":high90,"candle_at":latest[0],
            "quote_volume":latest[5]}

def _long_term_paper_live_price(symbol):
    """Fail-closed live mark for existing paper exits; independent of candle history and fundamentals."""
    if not market_is_active_spot_usdt(symbol):
        raise ValueError("Market is not an active Bitget spot/USDT pair")
    ticker=REAL.fetch_ticker(symbol) or {}
    stamp=ticker.get("timestamp"); now=time.time()
    if stamp is None or now-float(stamp)/1000>120 or float(stamp)/1000>now+30:
        raise RuntimeError("Fresh ticker unavailable; paper position management held")
    price=float(ticker.get("last") or 0)
    if not math.isfinite(price) or price<=0: raise RuntimeError("Live ticker price invalid")
    return price

def _long_term_paper_entry_signal(snapshot, assessment):
    if not assessment.get("complete") or float(assessment.get("score") or 0) < LONG_TERM_PAPER_MIN_SCORE:
        return False, "Fundamental score incomplete or below paper threshold"
    p=snapshot["price"]; low=snapshot["low30"]; rsi=snapshot["rsi"]
    near_low = low > 0 and p <= low*1.12
    momentum_turn = p > snapshot["previous"] and p >= snapshot["ma5"] and snapshot["ma5"] >= snapshot["ma20"]
    if near_low and 25 <= rsi <= 45 and momentum_turn:
        return True, "Verified fundamentals plus near-30-day-low RSI recovery"
    return False, "No confirmed low-zone and RSI recovery entry"

def _long_term_paper_auto_position(symbol, now=None):
    now=int(now or time.time())
    c=conn(True)
    try:
        state=c.execute("SELECT * FROM long_term_paper_state WHERE symbol=?",(symbol,)).fetchone()
        pos=c.execute("SELECT * FROM long_term_positions WHERE symbol=? AND status='OPEN' AND quantity>0",(symbol,)).fetchone()
    finally:c.close()
    # Manage existing paper risk from a fresh live ticker; do not require 60 daily candles or a fundamental score to exit.
    if pos:
        live_price=_long_term_paper_live_price(symbol)
        peak=max(float(state["peak_price"] or 0) if state else 0,live_price)
        entry=float(pos["avg_entry"]); change=(live_price/entry-1)*100 if entry else 0
        drawdown=(live_price/peak-1)*100 if peak else 0
        reason=None
        if change <= -LONG_TERM_PAPER_STOP_PCT: reason="Paper hard stop"
        elif change >= LONG_TERM_PAPER_TAKE_PROFIT_PCT: reason="Paper take-profit target"
        elif peak>entry and drawdown <= -LONG_TERM_PAPER_TRAIL_PCT: reason="Paper trailing protection"
        c=conn(True)
        try:
            c.execute("""INSERT INTO long_term_paper_state(symbol,peak_price,updated_at) VALUES(?,?,?)
                ON CONFLICT(symbol) DO UPDATE SET peak_price=MAX(long_term_paper_state.peak_price,excluded.peak_price),updated_at=excluded.updated_at""",
                (symbol,peak,now));c.commit()
        finally:c.close()
        if reason:
            result=long_term_paper_sell(symbol,reason)
            c=conn(True)
            try:c.execute("UPDATE long_term_paper_state SET last_exit_at=?,last_action='SELL',last_action_at=?,updated_at=? WHERE symbol=?",
                          (now,now,now,symbol));c.commit()
            finally:c.close()
            return {"symbol":symbol,"action":"SELL","reason":reason,"result":result}
        return {"symbol":symbol,"action":"HOLD","reason":"Position retained; exit thresholds not reached"}
    if state and now-int(state["last_exit_at"] or 0)<LONG_TERM_PAPER_REENTRY_COOLDOWN:
        return {"symbol":symbol,"action":"WAIT","reason":"Re-entry cooldown active"}
    assessment=long_term_assessment(symbol,now)
    if not assessment.get("complete") or float(assessment.get("score") or 0)<LONG_TERM_PAPER_MIN_SCORE:
        return {"symbol":symbol,"action":"HOLD","reason":"Fundamental data incomplete or below paper threshold"}
    snapshot=_long_term_paper_market_snapshot(symbol)
    signal,reason=_long_term_paper_entry_signal(snapshot,assessment)
    if not signal:return {"symbol":symbol,"action":"WAIT","reason":reason}
    wallet=long_term_paper_wallet()
    debit=min(wallet["free_usdt"],wallet["free_usdt"]*LONG_TERM_PAPER_POSITION_PCT/100)
    if debit<MIN_ORDER_USDT:return {"symbol":symbol,"action":"WAIT","reason":"Virtual cash below minimum paper order"}
    result=long_term_paper_buy(symbol,debit)
    c=conn(True)
    try:
        c.execute("""INSERT INTO long_term_paper_state(symbol,peak_price,last_action,last_action_at,updated_at)
            VALUES(?,?,'BUY',?,?) ON CONFLICT(symbol) DO UPDATE SET peak_price=excluded.peak_price,
            last_action='BUY',last_action_at=excluded.last_action_at,updated_at=excluded.updated_at""",
            (symbol,snapshot["price"],now,now));c.commit()
    finally:c.close()
    return {"symbol":symbol,"action":"BUY","reason":reason,"result":result}

def long_term_paper_auto_pass():
    """Automated virtual trading only; every coin is independently fail-closed."""
    if not LONG_TERM_PAPER_AUTO_ENABLED:return []
    if not REAL:return []
    c=conn(True)
    try:symbols=[r["symbol"] for r in c.execute("SELECT symbol FROM long_term_coins WHERE status='MARKED' ORDER BY marked_at")]
    finally:c.close()
    results=[]
    for sym in symbols:
        try:
            results.append(_long_term_paper_auto_position(sym))
        except Exception as e:
            log(f"Long-Term paper auto {sym}: {str(e)[:140]}")
            results.append({"symbol":sym,"action":"BLOCKED","reason":str(e)[:180]})
        time.sleep(1)
    return results

def long_term_paper_auto_loop():
    time.sleep(90)
    while True:
        try:
            with LONG_TERM_PAPER_ENGINE_LOCK:
                long_term_paper_auto_pass()
        except Exception as e:log(f"Long-Term paper auto loop: {str(e)[:160]}")
        threading.Event().wait(LONG_TERM_PAPER_AUTO_INTERVAL)

def long_term_collect_loop():
    """Low-frequency public-data refresh; no source data directly creates a BUY score."""
    time.sleep(45)
    while True:
        try: long_term_refresh_all()
        except Exception as e: log(f"Long Term collector loop: {str(e)[:120]}")
        threading.Event().wait(LONG_TERM_DATA_REFRESH_SECONDS)

# ---------------- LONG TERM MODE: isolated research and reserve foundation ----------------
LONG_TERM_CRITERIA = (
    "buyback_burn", "volume", "completed_unlock_cycle",
    "utility_adoption", "development_sustainability"
)
LONG_TERM_CRITERION_LABELS = {
    "buyback_burn": "Buyback and burn",
    "volume": "Volume",
    "completed_unlock_cycle": "Completed unlock cycle",
    "utility_adoption": "Utility and adoption",
    "development_sustainability": "Development and sustainability"
}
# Provisional display bands only; they are not entry/exit thresholds until explicitly approved.
LONG_TERM_SCORE_BANDS = (
    (80, "EXCELLENT"), (65, "STRONG"), (50, "CAUTION"),
    (35, "WEAK"), (20, "CRITICAL"), (0, "POTENTIAL LOST")
)

def long_term_mark_coin(symbol, chain="", contract_address="", notes="", coingecko_id="", defillama_slug="", github_repo="", official_disclosure_url=""):
    """Mark a Long Term research candidate only; this never places an order or allocates funds."""
    sym = str(symbol or "").upper().replace("-", "/").strip()
    if not sym: raise ValueError("A coin symbol is required")
    if "/" not in sym: sym = sym + "/USDT"
    base = sym.split("/", 1)[0]
    if base in STABLES: raise ValueError("Stablecoins cannot be marked as Long Term investment candidates")
    c = conn(True)
    try:
        slug = str(defillama_slug or "").strip().lower()
        repo = str(github_repo or "").strip()
        if slug and not re.fullmatch(r"[a-z0-9-]+", slug): raise ValueError("DefiLlama slug contains invalid characters")
        if repo and not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo): raise ValueError("GitHub repository must be owner/repo")
        c.execute("""INSERT INTO long_term_coins
                     (symbol,base,chain,contract_address,coingecko_id,defillama_slug,github_repo,official_disclosure_url,marked_at,status,notes)
                     VALUES(?,?,?,?,?,?,?,?,?,'MARKED',?)
                     ON CONFLICT(symbol) DO UPDATE SET chain=excluded.chain,
                     contract_address=excluded.contract_address,coingecko_id=excluded.coingecko_id,
                     defillama_slug=excluded.defillama_slug,github_repo=excluded.github_repo,
                     official_disclosure_url=excluded.official_disclosure_url,notes=excluded.notes""",
                  (sym, base, str(chain or "").strip(), str(contract_address or "").strip(),
                   str(coingecko_id or "").strip().lower(), slug, repo, str(official_disclosure_url or "").strip(),
                   int(time.time()), str(notes or "")[:500]))
        c.commit()
    finally: c.close()
    kv_set("lt_ai_at:" + sym, 0)
    return sym

def long_term_record_observation(symbol, criterion, score, evidence, source, observed_at=None,
                                 verified=False, expires_at=None, source_url=""):
    """Store sourced evidence. Scores are 0-20 per criterion; unverified/expired data never qualifies."""
    sym = str(symbol or "").upper().replace("-", "/").strip()
    if "/" not in sym: sym += "/USDT"
    criterion = str(criterion or "").strip().lower()
    if criterion not in LONG_TERM_CRITERIA: raise ValueError("Unknown Long Term criterion")
    if score is not None and not 0 <= float(score) <= 20: raise ValueError("Criterion score must be between 0 and 20")
    evidence, source = str(evidence or "").strip(), str(source or "").strip()
    if not evidence or not source: raise ValueError("Evidence and source are mandatory")
    if verified and not str(source_url or "").strip():
        raise ValueError("Verified evidence must include its source URL")
    c0 = conn(True)
    try:
        marked = c0.execute("SELECT 1 FROM long_term_coins WHERE symbol=?", (sym,)).fetchone()
    finally: c0.close()
    if not marked: raise ValueError("Mark the coin in Long Term before recording its evidence")
    observed = int(observed_at or time.time())
    expiry = int(expires_at) if expires_at is not None else None
    c = conn(True)
    try:
        c.execute("""INSERT INTO long_term_observations
            (symbol,criterion,score,evidence,source,source_url,observed_at,expires_at,verified)
            VALUES(?,?,?,?,?,?,?,?,?)""",
            (sym, criterion, float(score) if score is not None else None, evidence[:2000],
             source[:120], str(source_url or "")[:500], observed, expiry, int(bool(verified))))
        c.commit()
    finally: c.close()
    return True

def long_term_assessment(symbol, now=None):
    """Return a five-criterion assessment; incomplete/stale/unverified evidence cannot produce a score."""
    sym = str(symbol or "").upper().replace("-", "/").strip()
    if "/" not in sym: sym += "/USDT"
    now = int(now or time.time())
    c = conn(True)
    try:
        rows = [dict(r) for r in c.execute(
            "SELECT * FROM long_term_observations WHERE symbol=? ORDER BY observed_at DESC,id DESC", (sym,))]
    finally: c.close()
    latest = {}
    for row in rows:
        latest.setdefault(row["criterion"], row)
    criteria, scores = {}, []
    for key in LONG_TERM_CRITERIA:
        row = latest.get(key)
        valid = bool(row and row.get("verified") and row.get("evidence") and row.get("source")
                     and row.get("score") is not None
                     and row.get("expires_at") is not None and int(row["expires_at"]) > now
                     and int(row.get("observed_at") or 0) <= now)
        criteria[key] = {
            "label": LONG_TERM_CRITERION_LABELS[key],
            "score": float(row["score"]) if valid else None,
            "source": row.get("source") if row else None,
            "observed_at": int(row["observed_at"]) if row else None,
            "valid": valid,
            "evidence": row.get("evidence") if row else None
        }
        if valid: scores.append(float(row["score"]))
    if len(scores) != len(LONG_TERM_CRITERIA):
        return {"symbol": sym, "complete": False, "score": None, "status": "INCOMPLETE", "criteria": criteria}
    total = sum(scores)
    status = next(label for floor, label in LONG_TERM_SCORE_BANDS if total >= floor)
    return {"symbol": sym, "complete": True, "score": round(total, 1), "status": "PROVISIONAL " + status, "criteria": criteria}

def long_term_reserve_balance():
    """Ledger balance only; no funds are assigned until an explicit reserve-funding action is implemented."""
    c = conn(True)
    try:
        row = c.execute("SELECT COALESCE(SUM(amount_usdt-fee_usdt),0) AS balance FROM long_term_reserve_ledger").fetchone()
        return max(0.0, float(row["balance"] or 0))
    finally: c.close()

# Long-Term paper capital is a separate virtual account; it is never funded from the exchange wallet.
LONG_TERM_PAPER_START_USDT = max(10.0, _efloat("LONG_TERM_PAPER_START_USDT", "100"))
LONG_TERM_PAPER_SLIPPAGE_PCT = max(0.0, _efloat("LONG_TERM_PAPER_SLIPPAGE_PCT", str(PAPER_SLIPPAGE_PCT)))
LONG_TERM_PAPER_LOCK = threading.RLock()

def long_term_paper_wallet():
    now = int(time.time())
    c = conn(True)
    try:
        c.execute("INSERT OR IGNORE INTO long_term_paper_wallet(id,initial_usdt,free_usdt,created_at,updated_at) VALUES(1,?,?,?,?)",
                  (LONG_TERM_PAPER_START_USDT, LONG_TERM_PAPER_START_USDT, now, now))
        c.commit()
        row = c.execute("SELECT * FROM long_term_paper_wallet WHERE id=1").fetchone()
        positions = [dict(x) for x in c.execute(
            "SELECT symbol,quantity,avg_entry,invested_usdt,opened_at FROM long_term_positions WHERE status='OPEN' AND quantity>0")]
        realized = float(c.execute(
            "SELECT COALESCE(SUM(net_pnl_usdt),0) FROM long_term_cycles WHERE sell_at IS NOT NULL").fetchone()[0] or 0)
        return {"initial_usdt": float(row["initial_usdt"]), "free_usdt": float(row["free_usdt"]),
                "open_positions": positions, "invested_usdt": sum(float(x["invested_usdt"]) for x in positions),
                "realized_pnl_usdt": realized, "updated_at": int(row["updated_at"])}
    finally: c.close()

def _long_term_paper_quote(symbol, side):
    if not market_is_active_spot_usdt(symbol):
        raise ValueError(f"{symbol} is not a confirmed active Bitget spot/USDT market")
    ticker = REAL.fetch_ticker(symbol) or {}
    stamp = ticker.get("timestamp")
    if stamp is None or time.time() - float(stamp) / 1000 > 120 or float(stamp) / 1000 > time.time() + 30:
        raise RuntimeError("Long-Term paper order blocked: market ticker is missing or stale")
    key = "ask" if side == "buy" else "bid"
    price = float(ticker.get(key) or 0)
    if price <= 0: raise RuntimeError(f"Long-Term paper order blocked: live {key} quote is unavailable")
    slip = LONG_TERM_PAPER_SLIPPAGE_PCT / 100
    return price * (1 + slip if side == "buy" else 1 - slip)

def long_term_paper_buy(symbol, total_debit_usdt):
    """Explicit, manually requested paper buy; never calls an exchange order endpoint."""
    sym = str(symbol or "").upper().replace("-", "/").strip()
    if "/" not in sym: sym += "/USDT"
    base = sym.split("/", 1)[0]
    if base in STABLES or base == "BGB": raise ValueError("Stablecoins and BGB are excluded from Long-Term paper investment orders")
    amount = float(total_debit_usdt)
    if not math.isfinite(amount) or amount < MIN_ORDER_USDT:
        raise ValueError(f"Paper buy must be at least {MIN_ORDER_USDT:.2f} USDT including simulated fees")
    c0 = conn(True)
    try:
        if not c0.execute("SELECT 1 FROM long_term_coins WHERE symbol=?", (sym,)).fetchone():
            raise ValueError(f"{sym} must be marked in Long Term before a paper buy")
        if c0.execute("SELECT 1 FROM long_term_positions WHERE symbol=? AND status='OPEN' AND quantity>0", (sym,)).fetchone():
            raise ValueError(f"{sym} already has an open Long-Term paper position")
    finally: c0.close()
    assessment = long_term_assessment(sym)
    if not assessment.get("complete"):
        raise RuntimeError("Paper buy blocked: all five fundamental criteria need fresh, verified, sourced evidence")
    price = _long_term_paper_quote(sym, "buy")
    rate = _fee_rate(sym)
    quote_cost = amount / (1 + rate)
    fee = amount - quote_cost
    quantity = quote_cost / price
    if not math.isfinite(quantity) or quantity <= 0: raise RuntimeError("Paper buy quantity is invalid")
    now = int(time.time()); order_id = f"LTP-{time.time_ns()}"
    with LONG_TERM_PAPER_LOCK:
        c = conn(True)
        try:
            c.execute("BEGIN IMMEDIATE")
            if c.execute("SELECT 1 FROM long_term_positions WHERE symbol=? AND status='OPEN' AND quantity>0", (sym,)).fetchone():
                raise ValueError(f"{sym} already has an open Long-Term paper position")
            c.execute("INSERT OR IGNORE INTO long_term_paper_wallet(id,initial_usdt,free_usdt,created_at,updated_at) VALUES(1,?,?,?,?)",
                      (LONG_TERM_PAPER_START_USDT, LONG_TERM_PAPER_START_USDT, now, now))
            wallet = c.execute("SELECT free_usdt FROM long_term_paper_wallet WHERE id=1").fetchone()
            free = float(wallet["free_usdt"])
            if amount > free + 1e-9: raise ValueError(f"Insufficient Long-Term virtual USDT: {free:.2f} available")
            cycle_no = int(c.execute("SELECT COALESCE(MAX(cycle_no),0)+1 FROM long_term_cycles WHERE symbol=?", (sym,)).fetchone()[0])
            c.execute("UPDATE long_term_paper_wallet SET free_usdt=?,updated_at=? WHERE id=1", (round(free-amount, 8), now))
            c.execute("""INSERT INTO long_term_positions(symbol,quantity,avg_entry,invested_usdt,opened_at,status)
                         VALUES(?,?,?,?,?,'OPEN')
                         ON CONFLICT(symbol) DO UPDATE SET quantity=excluded.quantity,avg_entry=excluded.avg_entry,
                         invested_usdt=excluded.invested_usdt,opened_at=excluded.opened_at,status='OPEN'""",
                      (sym, quantity, amount/quantity, amount, now))
            c.execute("""INSERT INTO long_term_orders(order_id,symbol,side,amount,price,fee_usdt,status,created_at,updated_at)
                         VALUES(?,?, 'buy',?,?,?,'PAPER_FILLED',?,?)""",
                      (order_id, sym, quantity, price, fee, now, now))
            c.execute("""INSERT INTO long_term_cycles(symbol,cycle_no,buy_at,buy_price,quantity,fees_usdt)
                         VALUES(?,?,?,?,?,?)""", (sym, cycle_no, now, price, quantity, fee))
            c.commit()
        except Exception:
            c.rollback(); raise
        finally: c.close()
    return {"order_id": order_id, "symbol": sym, "quantity": quantity, "price": price,
            "debit_usdt": amount, "fee_usdt": fee, "cycle_no": cycle_no}

def long_term_paper_sell(symbol, reason="Manual paper exit"):
    """Close the complete Long-Term paper position using a fresh public bid; no live order endpoint."""
    sym = str(symbol or "").upper().replace("-", "/").strip()
    if "/" not in sym: sym += "/USDT"
    price = _long_term_paper_quote(sym, "sell")
    rate = _fee_rate(sym); now = int(time.time()); order_id = f"LTP-{time.time_ns()}"
    with LONG_TERM_PAPER_LOCK:
        c = conn(True)
        try:
            c.execute("BEGIN IMMEDIATE")
            pos = c.execute("SELECT * FROM long_term_positions WHERE symbol=? AND status='OPEN' AND quantity>0", (sym,)).fetchone()
            if not pos: raise ValueError(f"No open Long-Term paper position exists for {sym}")
            qty = float(pos["quantity"]); cost_basis = float(pos["invested_usdt"])
            gross = qty * price; fee = gross * rate; proceeds = gross - fee
            wallet = c.execute("SELECT free_usdt FROM long_term_paper_wallet WHERE id=1").fetchone()
            if not wallet: raise RuntimeError("Long-Term paper wallet is not initialised")
            c.execute("UPDATE long_term_paper_wallet SET free_usdt=?,updated_at=? WHERE id=1",
                      (round(float(wallet["free_usdt"])+proceeds, 8), now))
            c.execute("UPDATE long_term_positions SET quantity=0,invested_usdt=0,status='CLOSED' WHERE symbol=?", (sym,))
            c.execute("""INSERT INTO long_term_orders(order_id,symbol,side,amount,price,fee_usdt,status,created_at,updated_at)
                         VALUES(?,?, 'sell',?,?,?,'PAPER_FILLED',?,?)""",
                      (order_id, sym, qty, price, fee, now, now))
            cycle = c.execute("SELECT id,fees_usdt FROM long_term_cycles WHERE symbol=? AND sell_at IS NULL ORDER BY id DESC LIMIT 1", (sym,)).fetchone()
            if not cycle: raise RuntimeError("Open Long-Term paper cycle is missing; sale rolled back")
            pnl = proceeds - cost_basis
            c.execute("""UPDATE long_term_cycles SET sell_at=?,sell_price=?,net_pnl_usdt=?,
                         fees_usdt=?,exit_reason=? WHERE id=?""",
                      (now, price, pnl, float(cycle["fees_usdt"] or 0)+fee, str(reason)[:160], cycle["id"]))
            c.commit()
        except Exception:
            c.rollback(); raise
        finally: c.close()
    return {"order_id": order_id, "symbol": sym, "quantity": qty, "price": price,
            "proceeds_usdt": proceeds, "fee_usdt": fee, "net_pnl_usdt": pnl, "reason": reason}


def long_term_paper_wallet_text():
    wallet = long_term_paper_wallet()
    lines = ["💼 LONG-TERM VIRTUAL WALLET", "━━━━━━━━━━━━━━━━",
             f"Starting virtual capital: {wallet['initial_usdt']:,.2f} USDT",
             f"Available virtual cash: {wallet['free_usdt']:,.2f} USDT",
             f"Open position cost: {wallet['invested_usdt']:,.2f} USDT",
             f"Realised PnL: {wallet['realized_pnl_usdt']:+,.2f} USDT",
             f"Open positions: {len(wallet['open_positions'])}",
             "No real funds are held, transferred or traded."]
    for pos in wallet["open_positions"]:
        lines.append(f"{pos['symbol']}: {float(pos['quantity']):.8g} · cost {float(pos['invested_usdt']):.2f} USDT")
    return "\n".join(lines)

def long_term_dashboard_text():
    c = conn(True)
    try: coins = [dict(r) for r in c.execute("SELECT * FROM long_term_coins ORDER BY marked_at DESC")]
    finally: c.close()
    reserve = capital_reserve_snapshot()
    target = reserve["long_term_target"] if reserve else None
    funded = long_term_reserve_balance()
    lines = ["🌱 LONG TERM", "━━━━━━━━━━━━━━━━",
             f"Target reserve ({LONG_TERM_RESERVE_PCT:.0f}% of total tracked capital): {target:,.2f} USDT" if target is not None else "Target reserve: unavailable",
             f"Ledger-funded reserve: {funded:,.2f} USDT",
             f"Marked coins: {len(coins)}", "Execution: PAPER SIMULATION ONLY — live execution LOCKED",
             f"Unfunded reserve shortfall: {reserve['long_term_shortfall']:,.2f} USDT" if reserve else "Reserve status unavailable — Normal live buys fail closed.", ""]
    paper = long_term_paper_wallet()
    lines.extend([f"Virtual paper cash: {paper['free_usdt']:,.2f} USDT",
                  f"Paper invested cost: {paper['invested_usdt']:,.2f} USDT",
                  f"Paper realised PnL: {paper['realized_pnl_usdt']:+,.2f} USDT",
                  f"Paper open positions: {len(paper['open_positions'])}",
                  "Virtual wallet is independent of the exchange and the protected reserve.", ""])
    if not coins: lines.append("No coins marked yet.")
    for row in coins:
        a = long_term_assessment(row["symbol"])
        score = f'{a["score"]:.1f}/100 · {a["status"]}' if a["complete"] else "INCOMPLETE DATA · NO BUY"
        lines.append(f'{row["base"]}: {score}')
        c = conn(True)
        try: sources = [dict(x) for x in c.execute(
            "SELECT source,status,last_success,last_error FROM long_term_source_health WHERE symbol=? ORDER BY source",
            (row["symbol"],))]
        finally: c.close()
        if sources:
            lines.append("  Sources: " + " · ".join(f'{x["source"]} {x["status"]}' for x in sources))
        if a["complete"]:
            for key in LONG_TERM_CRITERIA:
                item=a["criteria"][key]
                lines.append(f'  {item["label"]}: {item["score"]:.0f}/20 · {item["source"]}')
    return "\n".join(lines)

def long_term_menu_kb():
    return inline([[("➕ Mark coin", "lt:mark"), ("🔄 Refresh", "lt:refresh")],
                   [("🧪 Paper Buy", "lt:buy"), ("🧾 Paper Sell", "lt:sell"), ("💼 Paper Wallet", "lt:wallet")],
                   [("⚡ Normal mode", "mode:normal"), ("🏠 Mode selector", "m:main")]])

# ---------------- MAIN ENGINE ----------------
def run_bot():
    try: saved_mode = kv_get("paper_mode", None)
    except Exception as e:
        log(f"account mode read failed; forcing Paper Mode: {str(e)[:100]}")
        saved_mode = "1"
    PAPER["on"] = (not LIVE_TRADING_ENABLED) or str(saved_mode if saved_mode is not None else "1") != "0"
    init_db(); restore_proposals(); apply_settings()
    kv_set("paper_mode", "1" if PAPER["on"] else "0")
    init_db()
    STATE["live_stop_gate"] = not PAPER["on"]
    log("PAPER MODE ON: virtual account only; real orders blocked" if PAPER["on"] else "LIVE MODE ON: real execution enabled with 10% aggregate live-buy cap")
    exchange.load_markets()
    health_scores()
    daily_row()
    if not DB_PERSISTENT and not gh_on():
        send_alert("⚠️ DATABASE STORAGE WARNING: configure a Render persistent disk and set RENDER_DISK_PATH=/var/data (or DB_PATH=/var/data/sniper.db); otherwise deploy/restart can erase positions, PnL and safety state.", layer="alert")
    if SELL_LEFTOVERS:
        if PAPER["on"]: sell_existing_coins()
        else: log("LIVE startup: SELL_LEFTOVERS is enabled; existing untracked wallet assets are not sold or adopted.")
    elif ADOPT_UNTRACKED:
        adopt_untracked()
    if not PAPER["on"]:
        verify_stops()
    if STARTUP_CLEAN:
        try: sweep_chat()
        except Exception as e: log(f"startup sweep err {e}")
    reset_display_layers()
    if not (STATE.get("stray_thread") and STATE["stray_thread"].is_alive()):
        STATE["stray_thread"] = threading.Thread(target=_stray_loop, daemon=True); STATE["stray_thread"].start()
    if not (STATE.get("catalog_thread") and STATE["catalog_thread"].is_alive()):
        STATE["catalog_thread"] = threading.Thread(target=_catalog_loop, daemon=True); STATE["catalog_thread"].start()
    if gh_on() and not (STATE.get("backup_thread") and STATE["backup_thread"].is_alive()):
        STATE["backup_thread"] = threading.Thread(target=_backup_loop, daemon=True); STATE["backup_thread"].start()
    if _BK["restored"]: send_alert("♻️ DATABASE RESTORED from GitHub backup: " + _BK["restored"] + "\nPositions, PnL and settings are back.", layer="alert")
    elif not gh_on(): send_alert("💾 GitHub backup is OFF. Add GITHUB_TOKEN in Render so the database is saved and restored automatically.", layer="alert")
    if not (STATE.get("stock_thread") and STATE["stock_thread"].is_alive()):
        STATE["stock_thread"] = threading.Thread(target=_stock_loop, daemon=True); STATE["stock_thread"].start()
    if not (STATE.get("flat_thread") and STATE["flat_thread"].is_alive()):
        STATE["flat_thread"] = threading.Thread(target=_flat_loop, daemon=True); STATE["flat_thread"].start()
    if not (STATE.get("day_thread") and STATE["day_thread"].is_alive()):
        STATE["day_thread"] = threading.Thread(target=_day_loop, daemon=True); STATE["day_thread"].start()
    if not (STATE.get("price_tech_reset_thread") and STATE["price_tech_reset_thread"].is_alive()):
        STATE["price_tech_reset_thread"] = threading.Thread(target=_price_technical_reset_loop, daemon=True); STATE["price_tech_reset_thread"].start()
    if not (STATE.get("newtok_thread") and STATE["newtok_thread"].is_alive()):
        STATE["newtok_thread"] = threading.Thread(target=_newtok_loop, daemon=True); STATE["newtok_thread"].start()
    if not (STATE.get("qualification_thread") and STATE["qualification_thread"].is_alive()):
        STATE["qualification_thread"] = threading.Thread(target=_qualification_loop, daemon=True); STATE["qualification_thread"].start()
    if not (STATE.get("watch_dca_thread") and STATE["watch_dca_thread"].is_alive()):
        STATE["watch_dca_thread"] = threading.Thread(target=_watch_dca_loop, daemon=True); STATE["watch_dca_thread"].start()
    if not (STATE.get("long_term_collector_thread") and STATE["long_term_collector_thread"].is_alive()):
        STATE["long_term_collector_thread"] = threading.Thread(target=long_term_collect_loop, daemon=True); STATE["long_term_collector_thread"].start()
    if not (STATE.get("long_term_paper_auto_thread") and STATE["long_term_paper_auto_thread"].is_alive()):
        STATE["long_term_paper_auto_thread"] = threading.Thread(target=long_term_paper_auto_loop, daemon=True); STATE["long_term_paper_auto_thread"].start()
    if not (STATE.get("live_inventory_thread") and STATE["live_inventory_thread"].is_alive()):
        STATE["live_inventory_thread"] = threading.Thread(target=_live_inventory_loop, daemon=True); STATE["live_inventory_thread"].start()
    if STATE.get("boot_recent", 0) >= 3 or STATE.get("boot_why", "").startswith("it was killed"):
        send_alert(f"♻️ RESTART NOTICE: started {STATE.get('boot_recent', 1)} time(s) in the last hour" + (f"; the last stop: {STATE['boot_why']}" if STATE.get("boot_why") else "") + f". Memory now {_mem_mb()} MB. Your settings and positions are restored from the latest backup.", layer="alert")
    ensure_keyboard(); send_alert(f"🚀 Bot started (v{BOT_VERSION})" + (" in 📝 PAPER MODE (virtual money)" if PAPER["on"] else " in ⚠️ LIVE MODE (10% aggregate buy cap)") + ". Continuous scanner enabled; top 15 market-cap coins excluded.", layer="alert"); last_scan = 0
    STATE["scan_continuous"] = True
    last_audit = time.time() - AUDIT_SECONDS + min(60, AUDIT_SECONDS); last_doc = time.time() - DOCTOR_SECONDS + min(120, DOCTOR_SECONDS)
    last_health_check = time.time() - HEALTH_CHECK_SECONDS + min(30, HEALTH_CHECK_SECONDS)
    while True:
        STATE["hb_engine"] = time.time()
        try:
            with LOCK:
                if PAPER["on"]: paper_tick()
                manage_positions(); verify_stops()
                if VERDICT_EXIT and time.time() - STATE.get("vexit_at", 0) >= 120 and not STATE.get("vexit_busy"):
                    STATE["vexit_busy"] = True
                    def _vx():
                        try: verdict_exit_pass()
                        except Exception as e: log(f"verdict exit pass: {str(e)[:80]}")
                        finally: STATE["vexit_busy"] = False
                    threading.Thread(target=_vx, daemon=True).start()
                if time.time() - STATE.get("manual_ai_review_at", 0) >= 900:
                    threading.Thread(target=review_manual_positions, daemon=True).start()
                if STATE.pop("force_scan", False): last_scan = 0; STATE["momentum_last_scan"] = 0
                if DOCTOR_SECONDS and time.time() - last_doc >= DOCTOR_SECONDS:
                    last_doc = time.time(); threading.Thread(target=_doctor_bg, daemon=True).start()
                if HEALTH_CHECK_SECONDS and time.time() - last_health_check >= HEALTH_CHECK_SECONDS:
                    last_health_check = time.time(); threading.Thread(target=health_watchdog, daemon=True).start()
                if AUDIT_SECONDS and time.time() - last_audit >= AUDIT_SECONDS:
                    last_audit = time.time(); audit_and_heal()
            # Never let a slow scanner delay the next 20-second position/stop-management cycle.
            if not STATE.get("scan_chain_started"):
                STATE["scan_chain_started"] = True
                STATE["scan_running"] = True; STATE["scan_started"] = time.time()
                threading.Thread(target=_scan_cycle_bg, daemon=True).start()
        except Exception as e: log(f"Loop Error: {e}")
        time.sleep(LOOP_SECONDS)

def scanner_watchdog():
    """Detect a wedged or missing scan cycle without overlapping a still-running scanner."""
    now = time.time()
    if STATE.get("scan_running"):
        last = float(STATE.get("scan_heartbeat") or STATE.get("scan_started") or now)
        age = now - last
        if age > SCAN_WATCHDOG_SECONDS:
            first = float(STATE.get("scan_stalled_at") or now)
            STATE["scan_stalled_at"] = first
            _alert_throttled("scanner_stalled", f"🚨 SCANNER STALLED: stage {STATE.get('scan_stage','unknown')} has made no progress for {int(age)} seconds. Discovery is not considered healthy.", every=300)
            if now - first >= SCAN_RESTART_GRACE_SECONDS:
                log("scanner watchdog: no progress after alert grace; restarting process to recover scanner thread")
                try: kv_set("last_exit", "scanner_stall"); backup_now(True)
                except Exception as _e: _swallow(_e)
                os._exit(1)
        return
    STATE.pop("scan_stalled_at", None)
    last_finish = float(STATE.get("scan_finished") or STATE.get("scan_started") or 0)
    last_success = float(STATE.get("scan_last_success") or STATE.get("scan_started") or 0)
    if last_success and now - last_success > SCAN_WATCHDOG_SECONDS:
        _alert_throttled("scanner_no_success", f"⚠️ SCANNER DATA STALE: no discovery stage has completed successfully for {int(now-last_success)} seconds; latest cycle status is {STATE.get('scan_health','unknown')}.", every=300)
    if STATE.get("scan_continuous", True) and (not last_finish or now - last_finish > max(SCAN_WATCHDOG_SECONDS, SCAN_SECONDS * 3)):
        lock = STATE.setdefault("scan_watchdog_lock", threading.Lock())
        if lock.acquire(False):
            try:
                if not STATE.get("scan_running"):
                    STATE["scan_running"] = True; STATE["scan_started"] = now; STATE["scan_heartbeat"] = now
                    send_alert("⚠️ Scanner heartbeat missing; watchdog restarted the discovery cycle.", layer="alert")
                    threading.Thread(target=_scan_cycle_bg, daemon=True).start()
            finally: lock.release()

def supervisor():
    th = {"engine": threading.Thread(target=run_bot, daemon=True), "telegram": threading.Thread(target=listen_telegram, daemon=True)}
    for t in th.values(): t.start()
    fn = {"engine": run_bot, "telegram": listen_telegram}
    while True:
        time.sleep(30)
        try: scanner_watchdog()
        except Exception as e: log(f"scanner watchdog error: {str(e)[:100]}")
        for name in list(th):
            if not th[name].is_alive():
                send_alert(f"🩺 {name} thread died; restarted."); log(f"restarting {name}")
                th[name] = threading.Thread(target=fn[name], daemon=True); th[name].start()
        if time.time() - STATE.get("kb_chk", 0) >= 45:      # keyboard carrier deleted by hand or by Telegram? bring it back
            STATE["kb_chk"] = time.time()
            try: restore_layers()
            except Exception as e: log(f"keyboard check err: {e}")
        if HANG_RESTART and time.time() - STATE["hb_engine"] > 600:
            send_alert("🩺 Trading loop hung 10 min; restarting service.")
            try: kv_set("last_exit", "hang"); backup_now(True)
            except Exception as _e: _swallow(_e)
            time.sleep(2); os._exit(1)

def _mem_mb():
    try:
        for ln in open("/proc/self/status"):
            if ln.startswith("VmRSS:"): return int(ln.split()[1]) // 1024
    except Exception as _e: _swallow(_e)
    return 0

def boot_check():
    """Tells you WHY the service restarted: normal stop (deploy / Render sleep), crash or memory kill, or a hung loop. Also counts restarts in the last hour."""
    prev = kv_get("run_flag"); why = kv_get("last_exit") or ""
    boots = [float(x) for x in (kv_get("boots", "") or "").split(",") if x][-11:] + [time.time()]
    kv_set("boots", ",".join(f"{x:.0f}" for x in boots)); kv_set("run_flag", "1"); kv_set("last_exit", "")
    recent = sum(1 for x in boots if time.time() - x < 3600)
    reason = {"hang": "the trading loop hung", "term": "a normal stop (deploy or Render restart)"}.get(why) or ("it was killed without warning (crash or out of memory)" if prev == "1" else "")
    return recent, reason

def _note_ping():
    STATE["last_ping"] = time.time(); STATE["pings"] = STATE.get("pings", 0) + 1
    try: STATE["ping_src"] = ("UptimeRobot" if "uptimerobot" in (_flask_request.headers.get("User-Agent", "").lower()) else "other") if _flask_request else "?"
    except Exception as _e: _swallow(_e)

@app.route('/')
def home():
    _note_ping(); return "Sniper Bot is running 24/7!"

@app.route('/health')
def health_route():
    _note_ping(); return {"status": "ok", "engine_beat_s": int(time.time() - STATE["hb_engine"])}

if __name__ == "__main__":
    log("=== STARTING APP ===")
    try: db_boot()
    except Exception as e: log(f"db_boot error: {e}")
    try:
        _saved_mode = kv_get("paper_mode", None)
        PAPER["on"] = (not LIVE_TRADING_ENABLED) or str(_saved_mode if _saved_mode is not None else "1") != "0"
    except Exception as e:
        PAPER["on"] = True
        _fallback_mode = "PAPER"
        log(f"account mode restore failed closed to {_fallback_mode}: {str(e)[:100]}")
    STATE["live_stop_gate"] = not PAPER["on"]
    try: STATE["boot_recent"], STATE["boot_why"] = boot_check()
    except Exception as e: log(f"boot_check: {e}")
    try:
        import signal
        _old_term = signal.getsignal(signal.SIGTERM)
        def _on_term(sig, frm):
            try: kv_set("run_flag", "0"); kv_set("last_exit", "term")
            except Exception as _e: _swallow(_e)
            try: log("SIGTERM: final backup"); backup_now(True)
            except Exception as _e: _swallow(_e)
            if callable(_old_term): _old_term(sig, frm)
            else: os._exit(0)
        signal.signal(signal.SIGTERM, _on_term)
    except Exception as e: log(f"signal setup skipped: {e}")
    prepare_telegram_polling()
    threading.Thread(target=supervisor, daemon=True).start()
    if TG_CHAT_ID.startswith("-") and not TG_USER_ID:
        log("SECURITY WARNING: TG_CHAT_ID is a group; set TG_USER_ID to the owner's numeric Telegram user ID. Group commands are ignored until configured.")
    app.run(host="0.0.0.0", port=_eint("PORT", 8080), threaded=True, use_reloader=False)
