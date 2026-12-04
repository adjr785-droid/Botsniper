import os, re, json, math, html, time, sqlite3, requests, ccxt, threading
from concurrent.futures import ThreadPoolExecutor
from flask import Flask

# ---------------- CONFIGURATION ----------------
API_KEY = os.getenv("BITGET_API_KEY")
API_SECRET = os.getenv("BITGET_API_SECRET")
API_PASSPHRASE = os.getenv("BITGET_API_PASSPHRASE")
TG_TOKEN = os.getenv("TG_TOKEN")
TG_CHAT_ID = str(os.getenv("TG_CHAT_ID", "")).strip()
GROQ_KEY = os.getenv("GROQ_API_KEY")
GEMINI_KEY = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
DB_PATH = os.getenv("DB_PATH", "sniper.db")
SELL_LEFTOVERS = os.getenv("SELL_LEFTOVERS", "0") == "1"
ADOPT_UNTRACKED = os.getenv("ADOPT_UNTRACKED", "1") == "1"
EXCLUDE_COINS = {c.strip().upper() for c in os.getenv("EXCLUDE_COINS", "BGB").split(",") if c.strip()}

# ---------------- STRATEGY ----------------
MIN_TRADE_USDT = 5.0
STEP_USDT = 5.0
MIN_ORDER_USDT = 1.02
RISK_PER_TRADE_PCT = 0.5
MAX_TRADE_PCT_OF_EQUITY = 20.0
MAX_OPEN_POSITIONS = 3
STOP_LOSS_PCT = 1.5
TP1_PCT = 2.5
TP1_SELL_FRACTION = 0.5
TRAIL_PCT = 1.0
DAILY_LOSS_LIMIT_PCT = 2.0
MIN_24H, MAX_24H = 1.5, 25.0
MIN_VOLUME_USDT = 5_000_000
RSI_MIN, RSI_MAX = 45.0, 68.0
MAX_EXTENSION_PCT = 3.0
LOOP_SECONDS = 20
SCAN_SECONDS = 60
HOURLY_BALANCE = os.getenv("HOURLY_BALANCE", "1") == "1"
BTC_RSI_MIN = 45.0
BTC_DROP_1H_PCT = 1.5
BREAKER_ERRORS, BREAKER_WINDOW = 5, 600
KEYBOARD = {"keyboard": [["💼 Portfolio", "🔎 Markets"], ["💬 Chat", "⚙️ System"]], "resize_keyboard": True, "is_persistent": True}
GATE_MAX_SPREAD_PCT = 0.3
GATE_MAX_15M_PCT = 4.0
REBUY_COOLDOWN_HOURS = 6
AUDIT_SECONDS = 300
HANG_RESTART = os.getenv("HANG_RESTART", "1") == "1"
STABLES = {'USDT', 'USDC', 'DAI', 'FDUSD', 'TUSD', 'USDD', 'USDE'}

# ---------------- STRATEGY SWITCHES ----------------
STRATEGY_PULLBACK = True
STRATEGY_MOMENTUM = True

# ---------------- MOMENTUM STRATEGY ----------------
MOMENTUM_SCAN_SECONDS   = 900
MOMENTUM_TOP_N          = 5
MOMENTUM_AI_POOL        = 8
MOMENTUM_MIN_VOLUME     = 20_000_000
MOMENTUM_MIN_SCORE      = 60
MOMENTUM_MAX_FAKE_RISK  = 40
MOMENTUM_MAX_CANDIDATES = 40
MOMENTUM_MAX_RSI_1H     = 63.0
MOMENTUM_MAX_RSI_4H     = 65.0
MOMENTUM_MAX_24H        = 25.0
MOMENTUM_AI_GATE        = True
MOMENTUM_AUTO_BUY       = True
MOMENTUM_RISK_PCT       = 0.4
MOMENTUM_ATR_STOP_MULT  = 2.0
MOMENTUM_ATR_TP1_MULT   = 3.0
MOMENTUM_MAX_STOP_PCT   = 5.0
MOMENTUM_MIN_RR         = 1.2
MOMENTUM_MAX_PER_DAY    = 1
MOMENTUM_TP1_SELL_FRACTION = 0.4
MOMENTUM_TRAIL_PCT      = 2.0
MOMENTUM_ANTI_CHASE_PRICE = 0.005
MOMENTUM_ANTI_CHASE_24H   = 1.0
MOMENTUM_RSI_DRIFT_MAX    = 5.0

# BTC behaviour for momentum
MOMENTUM_USE_BTC_FILTER           = False   # no BTC gate
MOMENTUM_USE_RELATIVE_STRENGTH    = True    # ← CHANGED: coin must beat BTC
MOMENTUM_RS_LOOKBACK_H            = 4
MOMENTUM_RS_MIN_PCT               = 3.0     # ← CHANGED: must beat BTC by 3% over 4h
MOMENTUM_BTC_DOWN_SAFETY          = True    # halve risk + tighten stop when BTC down
MOMENTUM_RISK_PCT_BTC_DOWN        = 0.2
MOMENTUM_ATR_STOP_MULT_BTC_DOWN   = 1.5

def _mk_ex():
    return ccxt.bitget({'apiKey': API_KEY, 'secret': API_SECRET, 'password': API_PASSPHRASE,
                        'enableRateLimit': True, 'options': {'createMarketBuyOrderRequiresPrice': False}})
_ENGINE_EX = _mk_ex()   # trading loop + scans (has its own rate-limit queue)
_UI_EX = _mk_ex()       # Telegram taps/commands/chat (own queue -> instant)

class _ExRouter:
    def __getattr__(self, name):
        if getattr(_L, "ctx", None) not in ("out", "chat"): return getattr(_ENGINE_EX, name)
        if not _UI_EX.markets:
            try:
                if _ENGINE_EX.markets: _UI_EX.set_markets(list(_ENGINE_EX.markets.values()))
                else: _UI_EX.load_markets()
            except Exception as e: log(f"ui markets sync err {e}")
        return getattr(_UI_EX, name)
exchange = _ExRouter()
app = Flask(__name__)
BOT_PAUSED = False
PENDING = {"action": None, "t": 0}
STATE = {"gates": [], "audit_open": {}, "hb_engine": time.time(), "hb_tg": time.time(),
         "chat": [], "btc_blocked": None, "errors": [], "rl": [], "breaker": False,
         "best": None, "last_stop_check": 0, "chat_mode": False,
         "momentum": [], "momentum_last_scan": 0}
LOCK = threading.RLock()

def log(*a): print(*a, flush=True)
_L = threading.local()
ALERT_KEEP = 6
PAGE_CHARS = 3300
STARTUP_CLEAN = os.getenv("STARTUP_CLEAN", "1") == "1"
SWEEP_SPAN = 400
_IDLOCK = threading.Lock()

class CtxPool(ThreadPoolExecutor):
    # worker threads inherit the caller's context so UI work stays on the UI exchange
    def submit(self, fn, *a, **k):
        ctx = getattr(_L, "ctx", None)
        def run(*aa, **kk):
            _L.ctx = ctx
            try: return fn(*aa, **kk)
            finally: _L.ctx = None
        return super().submit(run, *a, **k)

def _safe_int(x):
    try: return int(x)
    except (ValueError, TypeError): return None

def raw_send(msg, kb=None, mode=None):
    if not TG_TOKEN or not TG_CHAT_ID: return None
    body = {"chat_id": TG_CHAT_ID, "text": str(msg)[:4000]}
    if kb: body["reply_markup"] = kb
    if mode: body["parse_mode"] = mode
    r = tg_api("sendMessage", body)
    return (r.get("result") or {}).get("message_id") if r.get("ok") else None

def nav_kb(): return inline([[("💼 Portfolio", "pf:r"), ("🔎 Markets", "mk:0"), ("⚙️ System", "sys:panel")]])

def alert_layer(msg, kb=None):
    try: ring = json.loads(kv_get("alert_ring", "[]") or "[]")
    except Exception: ring = []
    ring = (ring + [f"{time.strftime('%H:%M', time.gmtime(time.time() + 3600))} {str(msg).strip()[:450]}"])[-ALERT_KEEP:]
    kv_set("alert_ring", json.dumps(ring, ensure_ascii=False))
    text = "🔔 ALERTS (latest last)\n" + "\n──────\n".join(ring)
    while len(text) > 3900 and len(ring) > 1: ring = ring[1:]; text = "🔔 ALERTS (latest last)\n" + "\n──────\n".join(ring)
    old = kv_get("alert_mid")
    mid = raw_send(text, kb if kb and "keyboard" in kb else inline([[("🗑 Clear", "al:clear")]]))
    if mid:
        kv_set("alert_mid", mid)
        if old:
            try: tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)})
            except Exception: pass

def send_alert(msg, kb=None, mode=None, layer=None):
    ctx = getattr(_L, "ctx", None)
    layer = layer or ("chat" if ctx == "chat" else "out" if ctx == "out" else "alert")
    if layer == "chat": track_chat(raw_send(msg, kb, mode))
    elif layer == "out": show(msg, None if (kb and "keyboard" in kb) else (kb or nav_kb()), mode)
    else: alert_layer(msg, kb)

def ensure_keyboard(force=False):
    if kv_get("kb_mid") and not force: return
    old = kv_get("kb_mid"); mid = raw_send("⌨️ Menu", KEYBOARD)
    if mid:
        kv_set("kb_mid", mid)
        if old:
            try: tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)})
            except Exception: pass

def note_error(kind, e=None):
    now = time.time(); msg = str(e or "")
    if "429" in msg or "rate limit" in msg.lower() or "too many" in msg.lower():
        STATE["rl"] = [x for x in STATE["rl"] if now - x < 3600] + [now]; return
    STATE["errors"] = [x for x in STATE["errors"] if now - x < BREAKER_WINDOW] + [now]
    if len(STATE["errors"]) >= BREAKER_ERRORS and not STATE["breaker"]:
        STATE["breaker"] = True; global BOT_PAUSED; BOT_PAUSED = True
        send_alert(f"🛑 CIRCUIT BREAKER: {BREAKER_ERRORS} errors in 10 min (last: {kind}). Buying paused.", layer="alert")

def tg_api(method, body, quiet=False):
    if not TG_TOKEN: return {}
    try:
        r = requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/{method}", json=body, timeout=10)
        try: data = r.json()
        except Exception: data = {}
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
    return {int(x) for x in (kv_get("disp_mid"), kv_get("alert_mid"), kv_get("kb_mid")) if str(x or "").isdigit()}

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

def clear_chat():
    n_mem = len(STATE.get("chat") or []); STATE["chat"] = []
    with _IDLOCK:
        ids = _ids_get("chat_ids"); kv_set("chat_ids", "[]")
    keep = _layer_ids(); ids = [i for i in ids if i not in keep]
    _del_many(ids); sweep_chat()
    show(f"🧹 Chat cleared — {len(ids)} chat messages deleted, AI memory reset ({n_mem}).\n(Telegram only lets bots delete messages from the last 48h.)",
         inline([[("⚙️ System", "sys:panel"), ("💼 Portfolio", "pf:r"), ("🔎 Markets", "mk:0")]]))

def _loading(mid=None):
    mid = mid or kv_get("disp_mid")
    if mid: tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(mid), "text": "⏳ Loading…"}, quiet=True)

def split_pages(text, size=PAGE_CHARS):
    pages, cur = [], ""
    for line in str(text).split("\n"):
        while len(line) > size:
            if cur: pages.append(cur); cur = ""
            pages.append(line[:size]); line = line[size:]
        if cur and len(cur) + len(line) + 1 > size: pages.append(cur); cur = line
        else: cur = f"{cur}\n{line}" if cur else line
    if cur: pages.append(cur)
    return pages or [""]

def pager_kb(kb, i, n):
    nav = [("◀ Prev" if i > 0 else "·", f"pg:{max(i-1, 0)}"), (f"{i+1}/{n}", f"pg:{i}"), ("Next ▶" if i < n - 1 else "·", f"pg:{min(i+1, n-1)}")]
    rows = [[{"text": t, "callback_data": d} for t, d in nav]]
    if kb and "inline_keyboard" in kb: rows += kb["inline_keyboard"]
    return {"inline_keyboard": rows}

def show(text, kb=None, mode=None, mid=None, page=None):
    text = str(text)
    if mode is None and len(text) > PAGE_CHARS:
        pages = split_pages(text); STATE["pg"] = {"text": text, "kb": kb}
        i = min(max(page or 0, 0), len(pages) - 1)
        text = f"{pages[i]}\n\n📄 {i+1}/{len(pages)}"; kb = pager_kb(kb, i, len(pages))
    elif page is None: STATE["pg"] = None
    if not mid: mid = kv_get("disp_mid")
    body = {"chat_id": TG_CHAT_ID, "text": text[:4000]}
    if kb: body["reply_markup"] = kb
    if mode: body["parse_mode"] = mode
    if mid and int(mid) in {int(x) for x in (kv_get("alert_mid"), kv_get("kb_mid")) if str(x or "").isdigit()}:
        mid = None   # never draw the output layer on top of the alert/menu layer
    if mid:
        r = tg_api("editMessageText", {**body, "message_id": int(mid)}, quiet=True)
        if r.get("ok") or "not modified" in str(r.get("description", "")): return
        log(f"show edit failed mid={mid}: {str(r.get('description','?'))[:120]}")
    r = tg_api("sendMessage", body)
    if r.get("ok"):
        kv_set("disp_mid", r["result"]["message_id"])
        if mid: tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid)}, quiet=True)

def inline(rows): return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in r] for r in rows]}

# ---------------- DATABASE ----------------
def conn():
    c = sqlite3.connect(DB_PATH, timeout=10); c.row_factory = sqlite3.Row; return c

def init_db():
    c = conn()
    c.execute('''CREATE TABLE IF NOT EXISTS positions (symbol TEXT PRIMARY KEY, entry_price REAL, quantity REAL, stop_loss REAL, peak_price REAL, opened_at INTEGER, tp1_done INTEGER DEFAULT 0)''')
    for col, typ in [("tp1_done", "INTEGER DEFAULT 0"), ("tp1_price", "REAL"), ("trail_pct", "REAL"), ("kind", "TEXT DEFAULT 'pullback'")]:
        try: c.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")
        except Exception: pass
    c.execute('''CREATE TABLE IF NOT EXISTS daily (day TEXT PRIMARY KEY, start_equity REAL, pnl REAL)''')
    c.execute('''CREATE TABLE IF NOT EXISTS trades (ts INTEGER, symbol TEXT, entry REAL, exit REAL, qty REAL, pnl REAL, reason TEXT)''')
    c.execute('''CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)''')
    c.commit(); c.close()

def kv_get(k, d=None):
    c = conn(); r = c.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone(); c.close(); return r['v'] if r else d
def kv_set(k, v):
    c = conn(); c.execute("INSERT OR REPLACE INTO kv VALUES (?,?)", (k, str(v))); c.commit(); c.close()
def log_trade(sym, entry, px, qty, pnl, reason):
    c = conn(); c.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?)", (int(time.time()), sym, entry, px, qty, pnl, reason)); c.commit(); c.close()
def get_positions():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM positions")]; c.close(); return rows

def add_position(sym, entry, qty, sl, tp1_price=None, trail_pct=None, kind="pullback"):
    c = conn()
    c.execute("INSERT OR REPLACE INTO positions (symbol,entry_price,quantity,stop_loss,peak_price,opened_at,tp1_done,tp1_price,trail_pct,kind) VALUES (?,?,?,?,?,?,0,?,?,?)",
              (sym, entry, qty, sl, entry, int(time.time()), tp1_price, trail_pct, kind))
    c.commit(); c.close()

def update_position(sym, **kw):
    if not kw: return
    c = conn(); c.execute(f"UPDATE positions SET {','.join(k+'=?' for k in kw)} WHERE symbol=?", (*kw.values(), sym)); c.commit(); c.close()
def remove_position(sym, reason=""):
    c = conn(); c.execute("DELETE FROM positions WHERE symbol=?", (sym,)); c.commit(); c.close()
def today(): return time.strftime("%Y-%m-%d", time.gmtime())

def equity():
    try:
        bal = exchange.fetch_balance()
        totals = bal.get('total') or {}
        eq = float(totals.get('USDT', 0) or 0)
        for coin, amount in totals.items():
            amount = float(amount or 0); coin = str(coin).upper()
            if amount <= 0 or coin == 'USDT': continue
            if coin in STABLES: eq += amount; continue
            sym = f"{coin}/USDT"
            if sym not in exchange.markets: raise ValueError(f"Cannot value {coin}")
            price = exchange.fetch_ticker(sym).get('last')
            if not price or float(price) <= 0: raise ValueError(f"Cannot value {coin}")
            eq += amount * float(price)
        return eq
    except Exception as e:
        log(f"equity err {e}"); return 0.0

def daily_row():
    c = conn(); r = c.execute("SELECT * FROM daily WHERE day=?", (today(),)).fetchone()
    if not r:
        c.execute("INSERT INTO daily VALUES (?,?,0)", (today(), equity())); c.commit()
        r = c.execute("SELECT * FROM daily WHERE day=?", (today(),)).fetchone()
    r = dict(r); c.close(); return r
def record_pnl(pnl):
    daily_row(); c = conn(); c.execute("UPDATE daily SET pnl=pnl+? WHERE day=?", (pnl, today())); c.commit(); c.close()
def trading_allowed():
    if BOT_PAUSED: return False
    d = daily_row()
    return not (d['start_equity'] > 0 and d['pnl'] <= -d['start_equity'] * DAILY_LOSS_LIMIT_PCT / 100)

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
        closes = [x[4] for x in exchange.fetch_ohlcv(sym, '1h', limit=60)]
        if len(closes) < 20: return False, None, None
        price = closes[-1]; ma5 = sum(closes[-5:]) / 5; ma10 = sum(closes[-10:]) / 10
        rsi = rsi_wilder(closes); ext = (price / ma10 - 1) * 100
        ok = price > ma5 > ma10 and rsi is not None and RSI_MIN <= rsi <= RSI_MAX and ext <= MAX_EXTENSION_PCT
        return ok, rsi, ext
    except Exception as e:
        log(f"setup err {sym}: {e}"); return False, None, None

def btc_ok():
    try:
        closes = [x[4] for x in exchange.fetch_ohlcv('BTC/USDT', '1h', limit=60)]
        rsi = rsi_wilder(closes); drop = (closes[-1] / closes[-2] - 1) * 100
        ok = rsi is not None and rsi >= BTC_RSI_MIN and drop > -BTC_DROP_1H_PCT
        prev = STATE["btc_blocked"]
        if prev is not None and prev == ok: send_alert(f"₿ BTC filter {'cleared' if ok else 'ON'}")
        STATE["btc_blocked"] = not ok; STATE["btc"] = (rsi, drop); return ok
    except Exception as e:
        note_error("btc", e)
        if STATE.get("btc_blocked") is not True: send_alert("⚠️ BTC data unavailable; pullback buying blocked.")
        STATE["btc_blocked"] = True; STATE["btc"] = None; return False

def ask_ai(symbol, change, volume, rsi):
    if not GROQ_KEY: return "BUY", "No AI key (rules only)"
    prompt = (f"Coin: {symbol}. 24h change: {change:.1f}%. Volume: ${volume/1e6:.1f}M. 1h RSI: {rsi:.1f}. "
              f"The bot's hard rule blocks buying if RSI > {RSI_MAX}. "
              "As an AI risk manager, independently verify the RSI. If overbought (> 65), reply SKIP. "
              "Otherwise, evaluate if a small long trade is reasonable or a pump-and-dump. "
              "Reply EXACTLY as:\nDECISION: BUY or SKIP\nREASON: one short sentence")
    try:
        r = requests.post("https://api.groq.com/openai/v1/chat/completions",
            headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
            json={"model": "llama-3.3-70b-versatile", "messages": [{"role": "user", "content": prompt}], "temperature": 0.2}, timeout=20)
        text = r.json()['choices'][0]['message']['content']
        m = re.search(r'DECISION:\s*\**\s*(BUY|SKIP)', text.upper())
        reason = text.split("REASON:")[-1].strip() if "REASON:" in text.upper() else "No reason"
        return (m.group(1) if m else "SKIP"), reason
    except Exception as e:
        log(f"AI ERR: {e}"); return "SKIP", "AI unavailable"

def ask_ai_momentum(symbol, change, volume, rsi_1h, rsi_4h, score, risk):
    if not GROQ_KEY: return "BUY", "No AI key (rules only)"
    prompt = (f"Coin: {symbol}. 24h change: {change:.1f}%. Volume: ${volume/1e6:.1f}M. "
              f"1h RSI: {rsi_1h:.1f}. 4h RSI: {rsi_4h:.1f}. "
              f"Momentum score: {score}/100. Fake-pump risk: {risk}/100. "
              "This coin passed technical filters (uptrend + volume + 1h RSI<=63 + 4h RSI<=65 + outperforming BTC). "
              "Assess if momentum is real and likely to continue, or a late-stage pump. "
              "Reply EXACTLY as:\nDECISION: BUY or SKIP\nREASON: one short sentence")
    try:
        r = requests.post("https://api.groq.com/openai/v1/chat/completions",
            headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
            json={"model": "llama-3.3-70b-versatile", "messages": [{"role": "user", "content": prompt}], "temperature": 0.2}, timeout=15)
        text = r.json()['choices'][0]['message']['content']
        m = re.search(r'DECISION:\s*\**\s*(BUY|SKIP)', text.upper())
        reason = text.split("REASON:")[-1].strip() if "REASON:" in text.upper() else "No reason"
        return (m.group(1) if m else "SKIP"), reason
    except Exception as e:
        log(f"AI momentum ERR: {e}"); return "SKIP", "AI unavailable"

# ---------------- ORDERS ----------------
def cancel_orders(sym):
    for trig in (False, True):
        try:
            for o in exchange.fetch_open_orders(sym, params={'trigger': True} if trig else {}):
                try: exchange.cancel_order(o['id'], sym, {'trigger': True} if trig else {})
                except Exception as e: log(f"cancel err {sym}: {e}")
        except Exception: pass

def place_stop(sym, qty, price):
    try:
        qty = float(exchange.amount_to_precision(sym, qty)); price = float(exchange.price_to_precision(sym, price))
        if qty <= 0: return None
        o = exchange.create_order(sym, 'market', 'sell', qty, None, {'triggerPrice': price}); return o.get('id')
    except Exception as e:
        log(f"stop err {sym}: {e}"); return None

def fill_info(o, sym, fallback_qty=0.0):
    px, filled = o.get('average') or o.get('price'), o.get('filled')
    if not px or not filled:
        try:
            time.sleep(1); o2 = exchange.fetch_order(o['id'], sym)
            px = o2.get('average') or o2.get('price') or px; filled = o2.get('filled') or filled; o = o2
        except Exception: pass
    if not px: px = exchange.fetch_ticker(sym)['last']
    if not filled: filled = fallback_qty
    fee = 0.0; coin = sym.split('/')[0]
    for f in ([o.get('fee')] if o.get('fee') else []) + list(o.get('fees') or []):
        if f and f.get('currency') == coin: fee += float(f.get('cost') or 0)
    return float(px), float(filled), fee

def market_sell(sym, qty):
    cancel_orders(sym); time.sleep(0.7)
    coin = sym.split('/')[0]
    free = float(exchange.fetch_balance()['free'].get(coin, 0) or 0)
    q = float(exchange.amount_to_precision(sym, min(qty, free)))
    if q <= 0: return None, 0.0
    o = exchange.create_market_sell_order(sym, q)
    px, filled, _ = fill_info(o, sym, q)
    return px, filled

def position_size():
    eq = equity()
    if eq <= 0: return 0.0
    free = math.floor(float(exchange.fetch_balance()['free'].get('USDT', 0) or 0) * 100) / 100
    if free < MIN_ORDER_USDT: return 0.0
    target = min((eq * RISK_PER_TRADE_PCT / 100) / (STOP_LOSS_PCT / 100), eq * MAX_TRADE_PCT_OF_EQUITY / 100)
    budget = min(target, free)
    if budget < MIN_ORDER_USDT: return 0.0
    spend = math.floor(budget / STEP_USDT) * STEP_USDT if budget >= STEP_USDT else budget
    return round(spend, 2) if spend >= MIN_ORDER_USDT else 0.0

def position_size_momentum(sl_pct, btc_down=False):
    eq = equity()
    if eq <= 0: return 0.0
    free = math.floor(float(exchange.fetch_balance()['free'].get('USDT', 0) or 0) * 100) / 100
    if free < MIN_ORDER_USDT: return 0.0
    risk_pct = MOMENTUM_RISK_PCT_BTC_DOWN if (btc_down and MOMENTUM_BTC_DOWN_SAFETY) else MOMENTUM_RISK_PCT
    risk_amt = eq * risk_pct / 100
    target = risk_amt / (sl_pct / 100) if sl_pct > 0 else 0
    cap = eq * MAX_TRADE_PCT_OF_EQUITY / 100
    budget = min(target, cap, free)
    if budget < MIN_ORDER_USDT: return 0.0
    return round(budget, 2)

def open_trade(sym, chg, rsi, reason):
    spend = position_size()
    if spend < MIN_ORDER_USDT: log(f"Not enough USDT"); return False
    o = exchange.create_market_buy_order(sym, spend)
    px, filled, fee = fill_info(o, sym, spend / exchange.fetch_ticker(sym)['last'])
    qty = max(0.0, filled - fee)
    sl = px * (1 - STOP_LOSS_PCT / 100)
    add_position(sym, px, qty, sl, kind="pullback")
    sid = place_stop(sym, qty, sl); time.sleep(1); sid = sid and stop_open(sym)
    send_alert(f"🟢 *PULLBACK BUY:* {sym}\nSpent ${spend:.2f} @ {px:.6g}\n24H {chg:+.1f}% | RSI {rsi:.0f}\nStop {sl:.6g} ({'✅' if sid else '⚠️'}) | Target +{TP1_PCT}%\n🧠 {reason}", layer="alert")
    return True

# ---------------- VERIFIED EXCHANGE STOP ----------------
def stop_open(sym):
    try: return any(o.get('side') == 'sell' for o in exchange.fetch_open_orders(sym, params={'trigger': True}))
    except Exception as e: note_error("stop check", e); return None

def ensure_stop(p):
    sym = p['symbol']
    if p['quantity'] * p['stop_loss'] < 1.05: return None
    st = stop_open(sym)
    if st is None or st: return st
    for _ in range(3):
        place_stop(sym, p['quantity'], p['stop_loss']); time.sleep(1)
        if stop_open(sym): send_alert(f"🛡 Stop re-placed: {sym} @ {p['stop_loss']:.6g}"); return True
    send_alert(f"⚠️ NO EXCHANGE STOP on {sym}!"); return False

def verify_stops():
    if time.time() - STATE["last_stop_check"] < 60: return
    STATE["last_stop_check"] = time.time()
    for p in get_positions(): ensure_stop(p)

# ---------------- MANAGE OPEN POSITIONS ----------------
def exit_position(p, price, why, qty=None):
    sym = p['symbol']; q = qty if qty else p['quantity']
    px, filled = market_sell(sym, q)
    if px is None: send_alert(f"⚠️ SELL NOT CONFIRMED for {sym}"); return
    pnl = (px - p['entry_price']) * filled; record_pnl(pnl); log_trade(sym, p['entry_price'], px, filled, pnl, why)
    if pnl < 0 and why.startswith("STOP"): kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600)
    if qty and qty < p['quantity'] - 1e-12: update_position(sym, quantity=p['quantity'] - filled)
    else: remove_position(sym, why)
    send_alert(f"{'🟢' if pnl >= 0 else '🔴'} *EXIT:* {why} {sym}\nSold @ {px:.6g} | PnL ${pnl:.2f}", layer="alert")

def manage_positions():
    pos = get_positions()
    if not pos: return
    try: totals = exchange.fetch_balance().get('total', {})
    except Exception as e: log(f"balance err {e}"); totals = None
    for p in pos:
        sym = p['symbol']
        try:
            price = exchange.fetch_ticker(sym)['last']; coin = sym.split('/')[0]
            is_mom = p.get('kind') == 'momentum'
            tp1_price = p.get('tp1_price') or (p['entry_price'] * (1 + TP1_PCT / 100))
            trail_pct = p.get('trail_pct') or TRAIL_PCT
            sell_frac = MOMENTUM_TP1_SELL_FRACTION if is_mom else TP1_SELL_FRACTION

            if totals is not None and float(totals.get(coin, 0) or 0) * price < 1.0:
                pnl = (p['stop_loss'] - p['entry_price']) * p['quantity']; record_pnl(pnl); log_trade(sym, p['entry_price'], p['stop_loss'], p['quantity'], pnl, "exchange stop"); kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600) if pnl < 0 else None; remove_position(sym, "exchange stop")
                send_alert(f"🔴 *EXCHANGE STOP* {sym} PnL ${pnl:.2f}", layer="alert"); continue

            peak = max(p['peak_price'] or p['entry_price'], price)
            if peak != p['peak_price']: update_position(sym, peak_price=peak)

            if not p['tp1_done']:
                if price <= p['stop_loss']: exit_position(p, price, "STOP")
                elif price >= tp1_price and p['quantity'] * price * min(sell_frac, 1 - sell_frac) < 1.05:
                    exit_position(p, price, "TP1 (small, all)")
                elif price >= tp1_price:
                    qty = p['quantity'] * sell_frac
                    exit_position(p, price, "TP1 (partial)", qty=qty)
                    left = [x for x in get_positions() if x['symbol'] == sym]
                    if left:
                        be = p['entry_price'] * 1.002
                        update_position(sym, tp1_done=1, stop_loss=be); place_stop(sym, left[0]['quantity'], be)
            else:
                trail = max(p['stop_loss'], peak * (1 - trail_pct / 100))
                if price <= trail: exit_position(p, price, "TRAILING EXIT")
        except Exception as e: log(f"Manage error {sym}: {e}"); note_error("manage", e)

# ---------------- PULLBACK GATE ----------------
def cooldown_left(sym):
    try: return max(0.0, float(kv_get("cd:" + sym, 0) or 0) - time.time())
    except Exception: return 0.0

def gain_15m(sym):
    c = [x[4] for x in exchange.fetch_ohlcv(sym, '5m', limit=6)]
    return (c[-1] / c[-4] - 1) * 100 if len(c) >= 4 else None

def gate_check(sym, t):
    fails = []; rsi = None
    try:
        pct, vol = t.get('percentage'), t.get('quoteVolume')
        if pct is None: fails.append("no 24H Change")
        elif not (MIN_24H < pct < MAX_24H): fails.append(f"24H Change {pct:+.1f}% outside {MIN_24H}-{MAX_24H}%")
        if not vol or vol < MIN_VOLUME_USDT: fails.append("volume too low")
        bid, ask = t.get('bid'), t.get('ask')
        if bid and ask:
            sp = (ask - bid) / ask * 100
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
    except Exception as e:
        fails.append(f"gate error: {str(e)[:60]}"); note_error("gate", e)
    return (not fails), fails, rsi

# ---------------- PULLBACK SCAN ----------------
def scan_and_buy():
    if not STRATEGY_PULLBACK: return False
    if not trading_allowed() or len(get_positions()) >= MAX_OPEN_POSITIONS: return False
    btc_clear = btc_ok()   # BTC down only blocks BUYING: the scan below keeps running so Gates and the scanner monitor stay fresh
    tickers = exchange.fetch_tickers(); cands = []
    held = {p['symbol'] for p in get_positions()}
    for sym, t in tickers.items():
        base = sym.split('/')[0]
        if not sym.endswith('/USDT') or ':' in sym or base in STABLES or base in EXCLUDE_COINS or sym in held: continue
        if re.search(r'\d+[LS]$', base): continue
        if (t.get('percentage') or 0) > 0 and (t.get('quoteVolume') or 0) > MIN_VOLUME_USDT and t.get('last'): cands.append((sym, t))
    cands.sort(key=lambda x: x[1].get('quoteVolume') or 0, reverse=True)
    STATE["gates"] = []
    for sym, t in cands[:12]:
        ok, fails, rsi = gate_check(sym, t); STATE["gates"].append((sym, ok, fails))
        if not ok: continue
        chg, vol = t['percentage'], t['quoteVolume']
        STATE["best"] = (sym, chg, rsi, time.time())
        if not btc_clear: continue
        decision, reason = ask_ai(sym, chg, vol, rsi)
        if decision == "BUY":
            try:
                if open_trade(sym, chg, rsi, reason): return True
            except Exception as e: log(f"Buy error {sym}: {e}"); note_error("buy", e)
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
        try: btc_1h = exchange.fetch_ohlcv('BTC/USDT', '1h', limit=MOMENTUM_RS_LOOKBACK_H + 2)
        except Exception as e: log(f"momentum BTC RS fetch err: {e}")
    cheap = []
    for sym, t in tickers.items():
        base = sym.split('/')[0]
        if not sym.endswith('/USDT') or ':' in sym: continue
        if base in STABLES or base in EXCLUDE_COINS: continue
        if re.search(r'\d+[LS]$', base): continue
        pct, vol = t.get('percentage'), t.get('quoteVolume') or 0
        if pct is None or pct < 3 or pct > MOMENTUM_MAX_24H or vol < MOMENTUM_MIN_VOLUME: continue
        cheap.append((sym, t))
    cheap.sort(key=lambda x: x[1].get('quoteVolume') or 0, reverse=True)
    out = []; mon = []
    for sym, t in cheap[:MOMENTUM_MAX_CANDIDATES]:
        try:
            o1h = exchange.fetch_ohlcv(sym, '1h', limit=60)
            o4h = exchange.fetch_ohlcv(sym, '4h', limit=30)
            ms, comp = momentum_score(sym, t, o1h, o4h)
            rsi_1h = comp.get("rsi"); cl = [c[4] for c in o1h] if o1h else []
            m = {"sym": sym, "score": ms, "price": t.get('last') or (cl[-1] if cl else 0), "pct": t.get('percentage') or 0,
                 "rsi": rsi_1h, "rsi_4h": None, "risk": 0, "rs": None, "ai_approved": None, "why": "",
                 "ma5": sum(cl[-5:]) / 5 if len(cl) >= 5 else None, "ma10": sum(cl[-10:]) / 10 if len(cl) >= 10 else None,
                 "ma20": sum(cl[-20:]) / 20 if len(cl) >= 20 else None}
            mon.append(m)
            if ms < 30: m["why"] = f"score {ms}<30"; continue
            if rsi_1h is None or rsi_1h > MOMENTUM_MAX_RSI_1H: m["why"] = "no RSI" if rsi_1h is None else f"RSI 1h {rsi_1h:.0f} high"; continue
            rsi_4h = rsi_wilder([c[4] for c in o4h]) if o4h and len(o4h) >= 20 else None
            m["rsi_4h"] = rsi_4h
            if rsi_4h is None or rsi_4h > MOMENTUM_MAX_RSI_4H: m["why"] = "no 4h RSI" if rsi_4h is None else f"RSI 4h {rsi_4h:.0f} high"; continue
            fr, hard, flags = fake_risk_score(sym, t, o1h)
            m["risk"] = fr
            if hard: m["why"] = "risk: " + ", ".join(flags)[:30]; continue
            # Relative strength — coin must outperform BTC over lookback
            if MOMENTUM_USE_RELATIVE_STRENGTH:
                if btc_1h is None or len(btc_1h) < MOMENTUM_RS_LOOKBACK_H + 1: m["why"] = "no BTC data for RS"; continue
                if len(o1h) < MOMENTUM_RS_LOOKBACK_H + 1: m["why"] = "short history"; continue
                btc_change = (btc_1h[-1][4] / btc_1h[-MOMENTUM_RS_LOOKBACK_H - 1][4] - 1) * 100
                coin_change = (o1h[-1][4] / o1h[-MOMENTUM_RS_LOOKBACK_H - 1][4] - 1) * 100
                rs = coin_change - btc_change; m["rs"] = rs
                if rs < MOMENTUM_RS_MIN_PCT: m["why"] = f"RS {rs:+.1f}% vs BTC"; continue
            else:
                rs = None
            atr = _atr(o1h, 14)
            if not atr: m["why"] = "no ATR"; continue
            out.append({"sym": sym, "score": ms, "risk": fr, "pct": t.get('percentage') or 0,
                        "flags": flags, "rsi": rsi_1h, "rsi_4h": rsi_4h,
                        "price": t.get('last') or 0, "vol": t.get('quoteVolume') or 0,
                        "atr": atr, "rs": rs, "ai_approved": None, "ai_reason": ""})
        except Exception as e: log(f"momentum score {sym}: {e}")
    out.sort(key=lambda x: x["score"], reverse=True)
    to_check = out[:min(MOMENTUM_AI_POOL, len(out))]

    if MOMENTUM_AI_GATE and to_check:
        def _check(r):
            try:
                dec, reason = ask_ai_momentum(r["sym"], r["pct"], r["vol"], r["rsi"], r["rsi_4h"], r["score"], r["risk"])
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
    approved.sort(key=lambda x: x["score"], reverse=True)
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
    if not trading_allowed(): return
    try: STATE["momentum"] = momentum_screener()
    except Exception as e: log(f"momentum_scan err: {e}")

def scan_and_buy_momentum():
    if not STRATEGY_MOMENTUM or not MOMENTUM_AUTO_BUY: return False
    if not trading_allowed() or len(get_positions()) >= MAX_OPEN_POSITIONS: return False
    if MOMENTUM_USE_BTC_FILTER and not btc_ok(): return False
    # ensure BTC state known (for reduced size logic) even if pullback is off
    if STATE.get("btc_blocked") is None: btc_ok()
    key = f"momo_count:{today()}"
    try: count = int(kv_get(key, 0) or 0)
    except Exception: count = 0
    if count >= MOMENTUM_MAX_PER_DAY: return False
    candidates = [r for r in (STATE.get("momentum") or []) if _is_buy_advice(r)]
    if not candidates: return False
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
            o1h = exchange.fetch_ohlcv(sym, '1h', limit=60)
            current_rsi_1h = rsi_wilder([c[4] for c in o1h])
            if current_rsi_1h is None or current_rsi_1h > MOMENTUM_MAX_RSI_1H: continue
            if abs(current_rsi_1h - r["rsi"]) > MOMENTUM_RSI_DRIFT_MAX: continue
            o4h = exchange.fetch_ohlcv(sym, '4h', limit=30)
            current_rsi_4h = rsi_wilder([c[4] for c in o4h]) if len(o4h) >= 20 else None
            if current_rsi_4h is None or current_rsi_4h > MOMENTUM_MAX_RSI_4H: continue
            ok, fails, _ = gate_check(sym, t)
            if not ok: continue
            atr = _atr(o1h, 14)
            if not atr or atr <= 0: continue
            stop_mult = MOMENTUM_ATR_STOP_MULT_BTC_DOWN if (btc_down and MOMENTUM_BTC_DOWN_SAFETY) else MOMENTUM_ATR_STOP_MULT
            sl = price - stop_mult * atr
            tp1 = price + MOMENTUM_ATR_TP1_MULT * atr
            sl_pct = (price - sl) / price * 100
            tp_pct = (tp1 - price) / price * 100
            if sl_pct <= 0 or sl_pct > MOMENTUM_MAX_STOP_PCT: continue
            if tp_pct / sl_pct < MOMENTUM_MIN_RR: continue
            spend = position_size_momentum(sl_pct, btc_down=btc_down)
            if spend < MIN_ORDER_USDT: return False
            o = exchange.create_market_buy_order(sym, spend)
            px, filled, fee = fill_info(o, sym, spend / price)
            qty = max(0.0, filled - fee)
            if qty <= 0: return False
            add_position(sym, px, qty, sl, tp1_price=tp1, trail_pct=MOMENTUM_TRAIL_PCT, kind="momentum")
            sid = place_stop(sym, qty, sl); time.sleep(1); sid = sid and stop_open(sym)
            kv_set(key, count + 1)
            kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600)
            btc_note = "⚠️ BTC DOWN (reduced size)" if btc_down else "✅ BTC ok"
            rs_note = f"RS +{r['rs']:.1f}% vs BTC" if r.get("rs") is not None else "RS off"
            send_alert(
                f"🚀 *MOMENTUM BUY:* {sym}\n"
                f"Spent ${spend:.2f} @ {px:.6g} | {btc_note}\n"
                f"Score {r['score']}/100 | Risk {r['risk']}/100 | {rs_note}\n"
                f"RSI {r['rsi']:.0f} (1h) | {r['rsi_4h']:.0f} (4h)\n"
                f"Stop {sl:.6g} (−{sl_pct:.2f}%) | TP1 {tp1:.6g} (+{tp_pct:.2f}%)\n"
                f"Trail {MOMENTUM_TRAIL_PCT}% after TP1 | {'✅ verified' if sid else '⚠️ pending'}\n"
                f"🧠 {r.get('ai_reason','')[:120]}",
                layer="alert")
            return True
        except Exception as e:
            log(f"momentum buy err {sym}: {e}"); note_error("momentum_buy", e)
    return False

# ---------------- EXISTING COINS ----------------
_TICKS = {"t": 0, "d": {}}
def _is_ui(): return getattr(_L, "ctx", None) in ("out", "chat")
def tickers_cached(ttl=15, force=False):
    if force or time.time() - _TICKS["t"] > ttl:
        _TICKS["d"] = exchange.fetch_tickers(); _TICKS["t"] = time.time()
    return _TICKS["d"]

def held_coins(bal=None):
    out = []
    totals = (bal or exchange.fetch_balance()).get('total', {})
    tk = {}
    if _is_ui():
        try: tk = tickers_cached()
        except Exception: tk = {}
    for coin, amount in totals.items():
        if not amount or amount <= 0 or coin in STABLES or coin.upper() in EXCLUDE_COINS: continue
        sym = f"{coin}/USDT"
        if sym not in exchange.markets: continue
        try: price = (tk.get(sym) or {}).get('last') or exchange.fetch_ticker(sym)['last']
        except Exception: continue
        if amount * price >= 1.0: out.append((sym, coin, float(amount), price))
    return out

def sell_existing_coins():
    try:
        sold, failed = [], []
        for sym, coin, amount, price in held_coins():
            try:
                px, filled = market_sell(sym, amount)
                if px is None: failed.append(coin); continue
                remove_position(sym, "sold"); sold.append(f"{coin} (~${filled*px:.2f})")
            except Exception as e: failed.append(coin); log(f"sell existing err {coin}: {e}")
        if sold: send_alert("🔴 SOLD COINS:\n" + ", ".join(sold), layer="alert")
        if failed: send_alert("⚠️ Could not sell: " + ", ".join(failed), layer="alert")
    except Exception as e: send_alert(f"⚠️ Sell error: {str(e)[:100]}")

def adopt_untracked():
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
            except Exception: pass
            sl = min(entry, price) * (1 - STOP_LOSS_PCT / 100)
            add_position(sym, entry, amount, sl, kind="adopted"); place_stop(sym, amount, sl); adopted.append(f"{coin}@{entry:.6g}")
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
    BOT_PAUSED = True; sell_all_positions(); sell_existing_coins()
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
        closes = [x[4] for x in exchange.fetch_ohlcv(sym, '1h', limit=40)]
        price = closes[-1]; ma5 = sum(closes[-5:]) / 5; ma10 = sum(closes[-10:]) / 10; rsi = rsi_wilder(closes)
        if price < ma5 < ma10 or (rsi is not None and rsi < 40): return "SELL", rsi
        return "HOLD", rsi
    except Exception: return "HOLD", None

def holdings_text():
    try: bal = exchange.fetch_balance()
    except Exception as e: return f"❌ Could not read the account: {str(e)[:120]}"
    free = float(bal['free'].get('USDT', 0) or 0); lines = ["💼 PORTFOLIO", "━━━━━━━━━━"]; coins_val = 0.0
    pos = {p['symbol']: p for p in get_positions()}
    coins = held_coins(bal)
    with CtxPool(max_workers=min(8, max(1, len(coins)))) as ex:
        verdicts = list(ex.map(lambda c: verdict(c[0]), coins)) if coins else []
    for (sym, coin, amount, price), (v, rsi) in zip(coins, verdicts):
        val = amount * price; coins_val += val; p = pos.get(sym)
        if p:
            pnl = (price - p['entry_price']) * amount
            tag = " 🚀" if p.get('kind') == 'momentum' else ""
            l2 = f"{tag}{(price/p['entry_price']-1)*100:+.2f}% (${pnl:+.2f}) | Entry {p['entry_price']:.6g} | Stop {p['stop_loss']:.6g}"
        else: l2 = "Not tracked by the bot"
        lines += [f"{'🟢' if p and price >= p['entry_price'] else '⚪'} {coin} ${val:.2f}", l2, f"RSI {rsi:.0f} | ➜ {v}" if rsi is not None else f"➜ {v}", ""]
    d = daily_row()
    lines += [f"💰 Total ${free + coins_val:.2f} | Cash ${free:.2f} | Coins ${coins_val:.2f}", f"Today PnL ${d['pnl']:+.2f}"]
    return "\n".join(lines)

def _px(p): return f"{p:,.2f}" if p >= 100 else (f"{p:.4f}" if p >= 0.1 else f"{p:.6f}")

def _table(title, rows):
    h = f"{'#':<2} {'Coin':<7} {'Price':>10} {'24H %':>10} {'Vol':>6}"
    body = "\n".join(f"{i:<2} {r[0][:7]:<7} {_px(r[3]):>10} {r[1]:>+9.1f}% {('$%.0fM' % (r[2]/1e6)):>6}" for i, r in enumerate(rows, 1))
    return f"<b>{title}</b>\n<pre>{h}\n{body}</pre>"

MK_PAGES = ["Gainers", "Losers", "Gates", "BTC", "Buy"]

def market_rows(force=False):
    c = STATE.get("mk")
    if c and not force and time.time() - c[0] < 30: return c[1]
    rows = []
    for sym, x in exchange.fetch_tickers().items():
        base = sym.split('/')[0]
        if sym.endswith('/USDT') and ':' not in sym and base not in STABLES and (x.get('quoteVolume') or 0) > MIN_VOLUME_USDT and x.get('percentage') is not None and x.get('last'):
            rows.append((base, x['percentage'], x['quoteVolume'], x['last']))
    STATE["mk"] = (time.time(), rows); return rows

def markets_page(n, force=False):
    n %= len(MK_PAGES); hdr = f"🔎 <b>MARKETS</b> · {n+1}/{len(MK_PAGES)}"
    try:
        if n == 0: return hdr + "\n" + _table("📈 Gainers", sorted([r for r in market_rows(force) if r[1] > 0], key=lambda r: r[1], reverse=True)[:8])
        if n == 1: return hdr + "\n" + _table("📉 Losers", sorted([r for r in market_rows(force) if r[1] < 0], key=lambda r: r[1])[:8])
        if n == 2: return hdr + "\n<pre>" + html.escape(gates_text()) + "</pre>"
        if n == 3:
            bt = STATE.get("btc"); b = STATE.get("best")
            lines = [hdr, "<b>₿ BTC</b>"]
            lines.append(f"RSI {bt[0]:.0f} | 1h {bt[1]:+.1f}% | {'BLOCKING' if STATE['btc_blocked'] else 'ok'}" if bt else "No BTC data yet.")
            if b and time.time() - b[3] < 900: lines.append(f"Best pullback: {b[0]} (24H {b[1]:+.1f}%, RSI {b[2]:.0f})")
            return "\n".join(lines)
        if n == 4:
            if force or STATE.get("momentum") is None:
                try: STATE["momentum"] = momentum_screener()
                except Exception as e: return f"{hdr}\n<pre>❌ Buy scan failed: {html.escape(str(e)[:120])}</pre>"
            held = {p['symbol'] for p in get_positions()}
            buys = [r for r in (STATE.get("momentum") or []) if _is_buy_advice(r) and r["sym"] not in held]
            try: momo_today = int(kv_get(f"momo_count:{today()}", 0) or 0)
            except Exception: momo_today = 0
            if STATE.get("btc_blocked"):
                btc_banner = "⚠️ <b>BTC DOWN</b> — scanner still running · momentum active, reduced size · must beat BTC by ≥3%"
            else:
                btc_banner = "✅ BTC ok — both strategies armed"
            status = f"🤖 auto-buy {momo_today}/{MOMENTUM_MAX_PER_DAY}" if MOMENTUM_AUTO_BUY and momo_today < MOMENTUM_MAX_PER_DAY else "⏸ daily limit used" if momo_today >= MOMENTUM_MAX_PER_DAY else "⚙️ advise-only"
            if not buys:
                return (f"{hdr}\n<b>🚀 BUY-ADVICE</b> {status}\n{btc_banner}\n"
                        f"<pre>No coins pass momentum + RSI 1h≤{int(MOMENTUM_MAX_RSI_1H)} & 4h≤{int(MOMENTUM_MAX_RSI_4H)}"
                        + (f" + RS ≥ {MOMENTUM_RS_MIN_PCT}%" if MOMENTUM_USE_RELATIVE_STRENGTH else "") + " + AI.</pre>\n" + monitor_text())
            th = f"{'#':<2} {'Coin':<7} {'Price':>10} {'24H%':>7} {'1h':>3} {'4h':>3} {'RS':>5} {'M':>3} {'R':>3}"
            body = "\n".join(
                f"{i:<2} {r['sym'].split('/')[0][:7]:<7} {_px(r.get('price') or 0):>10} {r['pct']:>+6.1f}% {int(r['rsi'] or 0):>3} {int(r['rsi_4h'] or 0):>3} "
                f"{(('+' + format(r['rs'], '.1f') + '%') if r.get('rs') is not None else '—'):>5} {r['score']:>3} {r['risk']:>3}"
                for i, r in enumerate(buys, 1))
            return f"{hdr}\n<b>🚀 BUY-ADVICE</b> — {status}\n{btc_banner}\n<pre>{th}\n{body}</pre>\n" + monitor_text()
    except Exception as e: return f"❌ Markets error: {html.escape(str(e)[:120])}"

def monitor_text():
    m = STATE.get("monitor")
    if not m or not m.get("rows"): return "🛰 <b>SCANNER MONITOR</b>\n<pre>No scan finished yet. Tap Refresh.</pre>"
    f = lambda v: _px(v) if v else "—"
    n = lambda v: f"{v:.0f}" if v is not None else "—"
    head = f"🛰 <b>SCANNER MONITOR</b> · {time.strftime('%H:%M', time.gmtime(m['t']))} UTC ({int((time.time() - m['t']) / 60)} min ago) · scanned {m['scored']} of {m['n']}"
    lines = []
    for i, r in enumerate(m["rows"][:5], 1):
        st = "✅ BUY-ADVICE" if _is_buy_advice(r) else (r.get("why") or "wait")
        lines.append(f"{i} {r['sym'].split('/')[0][:7]:<7} {f(r['price']):>10}  RSI {n(r['rsi'])}/{n(r['rsi_4h'])}  M{r['score']}")
        lines.append(f"  MA5 {f(r['ma5'])} | MA10 {f(r['ma10'])} | {r['pct']:+.1f}%")
        lines.append(f"  {st}")
    return head + "\n<pre>" + html.escape("\n".join(lines)) + "</pre>"

def mk_kb(n):
    n %= len(MK_PAGES); p, q = (n - 1) % len(MK_PAGES), (n + 1) % len(MK_PAGES)
    rows = [[("◀ " + MK_PAGES[p], f"mk:{p}"), (f"{n+1}/{len(MK_PAGES)}", f"mk:{n}"), (MK_PAGES[q] + " ▶", f"mk:{q}")]]
    if n == 4:
        held = {p['symbol'] for p in get_positions()}
        buys = [r for r in (STATE.get("momentum") or []) if _is_buy_advice(r) and r["sym"] not in held]
        for r in buys[:5]:
            base = r["sym"].split('/')[0]
            rows.append([(f"🔍 {base}", f"analyze:{base}")])
    rows.append([("🔄 Refresh", f"mkr:{n}")])
    return inline(rows)

def gates_text():
    g = STATE["gates"]
    if not g: return "🚦 GATES\nNo scan yet."
    out = ["🚦 GATES (pullback, last scan)", ""]
    for sym, ok, fails in g: out.append(f"{'✅' if ok else '⛔'} {sym.split('/')[0]}: " + ("passed" if ok else "; ".join(fails)))
    bt = STATE.get("btc")
    if bt: out += ["", f"₿ BTC RSI {bt[0]:.0f} | {'BLOCKING' if STATE['btc_blocked'] else 'ok'}"]
    return "\n".join(out)

def show_markets(n=0, mid=None, force=False): show(markets_page(n, force), mk_kb(n), "HTML", mid)
def show_portfolio(mid=None): show(holdings_text(), inline([[("🔄 Refresh", "pf:r"), ("⚙️ System", "sys:panel")]]), None, mid)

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
    buttons.append([("💼 Portfolio", "pf:r"), ("⚙️ System", "sys:panel")])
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
    return f"📊 STATS\nTrades {len(rows)} | Win rate {len(wins)/len(rows)*100:.0f}%\nTotal PnL ${tot:+.2f}"

def system_text():
    d = daily_row()
    try: momo_today = int(kv_get(f"momo_count:{today()}", 0) or 0)
    except Exception: momo_today = 0
    chat_len = len(STATE.get("chat") or [])
    pb_state = f"ON ({'BTC ok' if not STATE.get('btc_blocked') else 'BTC BLOCKING'})" if STRATEGY_PULLBACK else "OFF"
    mo_state = (f"ON (RS ≥ {MOMENTUM_RS_MIN_PCT}%)" if MOMENTUM_USE_RELATIVE_STRENGTH else "ON (no RS filter)") if STRATEGY_MOMENTUM else "OFF"
    return (f"⚙️ SYSTEM\nTrading: {'PAUSED' if BOT_PAUSED else 'active'}\n"
            f"Pullback: {pb_state}\n"
            f"Momentum: {mo_state}\n"
            f"BTC filter: {'BLOCKING' if STATE['btc_blocked'] else 'ok'}\n"
            f"Open {len(get_positions())}/{MAX_OPEN_POSITIONS} | Today PnL ${d['pnl']:+.2f}\n"
            f"Momentum buys: {momo_today}/{MOMENTUM_MAX_PER_DAY}\n"
            f"Chat: {'ON' if STATE.get('chat_mode') else 'off'} · {chat_len} messages")

def system_panel(mid=None):
    show(system_text(), inline([
        [("⏸ Pause", "sys:pause"), ("▶️ Resume", "sys:resume")],
        [("📊 Stats", "sys:stats"), ("🩺 Audit", "sys:audit")],
        [("💬 Chat", "sys:chat"), ("🧹 Clear chat", "chat:new")],
        [("🛑 Break", "sys:break")],
        [("💼 Portfolio", "pf:r"), ("🔎 Markets", "mk:0")],
    ]), None, mid)

def audit_system():
    issues = []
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
            if p['quantity'] * p['stop_loss'] >= 1.05 and stop_open(sym) is False:
                issues.append(f"{coin}: no verified exchange stop")
    except Exception as e: issues.append(f"account: {str(e)[:80]}")
    now = time.time()
    if now - STATE["hb_engine"] > 180: issues.append(f"engine silent {int(now-STATE['hb_engine'])}s")
    if now - STATE["hb_tg"] > 180: issues.append(f"telegram silent {int(now-STATE['hb_tg'])}s")
    return issues

# ---------------- SELF-HEAL ----------------
AUDIT_SECONDS = int(os.getenv("AUDIT_SECONDS", "900"))   # self-audit and repair every 15 min (0 = off)
QTY_DRIFT_PCT = 3.0                                       # database vs account quantity tolerance

def stop_orders(sym):
    """Open stop (trigger sell) orders for a symbol, or None when the exchange cannot be read."""
    try: return [o for o in exchange.fetch_open_orders(sym, params={'trigger': True}) if o.get('side') == 'sell']
    except Exception as e: note_error("stop list", e); return None

def _stop_price(o):
    try:
        v = o.get('triggerPrice') or o.get('stopPrice') or (o.get('info') or {}).get('triggerPrice')
        return float(v) if v else None
    except Exception: return None

def merge_duplicate_positions(fixed):
    """The same coin tracked twice (symbol variants): merge into one row with the summed quantity and the weighted entry."""
    groups = {}
    for p in get_positions(): groups.setdefault(p['symbol'].split('/')[0].split(':')[0].upper(), []).append(p)
    for coin, ps in groups.items():
        if len(ps) < 2: continue
        canon = [x for x in ps if x['symbol'] == f"{coin}/USDT"]          # keep the normal spot symbol the bot uses everywhere
        keep = canon[0] if canon else max(ps, key=lambda x: x['quantity'] * x['entry_price'])
        q = sum(x['quantity'] for x in ps); entry = sum(x['quantity'] * x['entry_price'] for x in ps) / q if q > 0 else keep['entry_price']
        update_position(keep['symbol'], quantity=q, entry_price=entry, peak_price=max((x['peak_price'] or 0) for x in ps),
                        opened_at=min((x['opened_at'] or int(time.time())) for x in ps))
        for x in ps:
            if x['symbol'] != keep['symbol']: cancel_orders(x['symbol']); remove_position(x['symbol'], "merged duplicate")
        fixed.append(f"{coin}: {len(ps)} duplicate rows merged into one ({q:.6g})")

def reconcile_balances(fixed, problems):
    """Make the database match the account: drop positions that are gone, fix drifted quantities, adopt untracked coins."""
    try: bal = exchange.fetch_balance(); totals = bal.get('total', {})
    except Exception as e: problems.append(f"account unreadable: {str(e)[:60]}"); return
    for p in get_positions():
        sym = p['symbol']; coin = sym.split('/')[0]
        try: price = exchange.fetch_ticker(sym)['last']
        except Exception: problems.append(f"no price for {sym}"); continue
        held = float(totals.get(coin, 0) or 0)
        if held * price < 1.0:
            cancel_orders(sym); remove_position(sym, "reconcile: not in account"); fixed.append(f"{coin}: not in the account, removed from tracking")
        elif abs(held - p['quantity']) > p['quantity'] * QTY_DRIFT_PCT / 100:
            update_position(sym, quantity=held); fixed.append(f"{coin}: quantity {p['quantity']:.6g} -> {held:.6g} to match the account")
    tracked = {p['symbol'].split('/')[0].split(':')[0].upper() for p in get_positions()}
    try: loose = [(c, a * px) for sym, c, a, px in held_coins(bal) if c.upper() not in tracked]
    except Exception as e: problems.append(f"untracked check failed: {str(e)[:60]}"); return
    if loose:
        names = ", ".join(f"{c} (~${v:.2f})" for c, v in loose)
        if ADOPT_UNTRACKED and not SELL_LEFTOVERS: adopt_untracked(); fixed.append(f"untracked coins now tracked with a stop: {names}")
        else: problems.append(f"untracked coins not managed: {names}")

def repair_stops(fixed, problems):
    """Exactly one exchange stop per position, with the right size and price: place missing ones, cancel duplicates, replace wrong ones."""
    for p in get_positions():
        sym = p['symbol']; coin = sym.split('/')[0]; q = p['quantity']
        if q * p['stop_loss'] < 1.05: continue
        orders = stop_orders(sym)
        if orders is None: problems.append(f"{coin}: stops unreadable"); continue
        def right(o):
            amt, px = o.get('amount'), _stop_price(o)
            return (amt is None or abs(float(amt) - q) <= q * 0.02) and (px is None or abs(px / p['stop_loss'] - 1) <= 0.005)
        good = [o for o in orders if right(o)]
        if len(orders) == 1 and len(good) == 1: continue
        keep = good[0] if good else None; cancelled = 0
        for o in orders:
            if o is keep: continue
            try: exchange.cancel_order(o['id'], sym, {'trigger': True}); cancelled += 1
            except Exception as e: log(f"cancel stop err {sym}: {e}")
        if keep is None:
            ok = ensure_stop(p)
            if ok: fixed.append(f"{coin}: " + ("wrong stop replaced" if orders else "missing stop placed") + f" @ {p['stop_loss']:.6g}")
            elif ok is False: problems.append(f"{coin}: could not place the exchange stop")
        elif cancelled: fixed.append(f"{coin}: {cancelled} duplicate stop(s) cancelled")

def audit_and_heal(manual=False):
    """Repair what can be repaired, then report what is left. Runs on a timer inside run_bot and on /audit."""
    fixed, problems = [], []
    with LOCK:
        for step in (merge_duplicate_positions, reconcile_balances, repair_stops):
            try:
                if step is merge_duplicate_positions: step(fixed)
                else: step(fixed, problems)
            except Exception as e: problems.append(f"{step.__name__} failed: {str(e)[:60]}"); note_error("heal", e)
    remaining = audit_system()
    for r in problems:
        if r not in remaining: remaining.append(r)
    if not (fixed or remaining) and not manual: return
    msg = "🩺 AUDIT"
    if fixed: msg += "\n🔧 Repaired:\n- " + "\n- ".join(fixed)
    if remaining: msg += "\n⚠️ Still wrong:\n- " + "\n- ".join(remaining)
    if not (fixed or remaining): msg += "\n✅ All checks passed."
    if not manual and msg == STATE.get("audit_last") and time.time() - STATE.get("audit_last_t", 0) < 21600: return   # same open problem: stay quiet for 6 h
    STATE["audit_last"], STATE["audit_last_t"] = msg, time.time()
    send_alert(msg)

def run_audit(): audit_and_heal(manual=True)

# ---------------- CHAT ----------------
def chat_context():
    pos = get_positions(); lines = []
    for p in pos:
        try: px = exchange.fetch_ticker(p['symbol'])['last']; lines.append(f"{p['symbol']} entry {p['entry_price']:.6g} now {px:.6g} ({(px/p['entry_price']-1)*100:+.2f}%) stop {p['stop_loss']:.6g}")
        except Exception: lines.append(p['symbol'])
    bt = STATE.get("btc"); d = daily_row()
    return (f"Open positions: {'; '.join(lines) or 'none'}. Today PnL ${d['pnl']:+.2f}. BTC: " + (f"RSI {bt[0]:.0f}, 1h {bt[1]:+.1f}%, filter {'BLOCKING' if STATE['btc_blocked'] else 'ok'}" if bt else "n/a"))

def groq_voice(model):
    def f(msgs):
        r = requests.post("https://api.groq.com/openai/v1/chat/completions", headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
                          json={"model": model, "messages": msgs, "temperature": 0.4, "max_tokens": 900}, timeout=20)
        if r.status_code == 429: raise RuntimeError("rate limit")
        if not r.ok: raise RuntimeError(f"HTTP {r.status_code}")
        return (r.json()["choices"][0]["message"]["content"] or "").strip()
    return f

def gemini_voice():
    def f(msgs):
        sysm = "\n".join(m["content"] for m in msgs if m["role"] == "system")
        con = [{"role": "model" if m["role"] == "assistant" else "user", "parts": [{"text": m["content"]}]} for m in msgs if m["role"] != "system"]
        r = None
        for model in ("gemini-2.5-flash", "gemini-2.0-flash"):
            r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent", headers={"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"},
                              json={"system_instruction": {"parts": [{"text": sysm}]}, "contents": con, "generationConfig": {"temperature": 0.4, "maxOutputTokens": 900}}, timeout=20)
            if r.ok or r.status_code not in (429, 404, 400, 503): break
        if r.status_code == 429: raise RuntimeError("rate limit")
        if not r.ok: raise RuntimeError(f"HTTP {r.status_code}")
        return "".join(x.get("text", "") for x in ((r.json().get("candidates") or [{}])[0].get("content") or {}).get("parts") or []).strip()
    return f

def chat_voices():
    v = []
    if GROQ_KEY: v.append(("🧠 Groq · Llama", groq_voice("llama-3.3-70b-versatile")))
    if GEMINI_KEY: v.append(("✨ Gemini", gemini_voice()))
    if GROQ_KEY: v.append(("⚡ Groq · GPT-OSS", groq_voice("openai/gpt-oss-20b")))
    return v

def chat_room(text):
    voices = chat_voices()
    if not voices: send_alert("No AI key set."); return
    system = ("You are the user's crypto trading partner. Answer briefly. For buy/sell/hold use: My lean, For, Against. Never promise profit; advisory only. "
              f"Bot data: {chat_context()}")
    try: tg_api("sendChatAction", {"chat_id": TG_CHAT_ID, "action": "typing"})
    except Exception: pass
    def ask(name, fn):
        try:
            msgs = [{"role": "system", "content": system}] + STATE["chat"][-10:] + [{"role": "user", "content": text}]
            return (name, fn(msgs) or None, None)
        except Exception as e: return (name, None, str(e)[:120])
    results = [None] * len(voices)
    with CtxPool(max_workers=len(voices)) as ex:
        futures = [ex.submit(ask, name, fn) for name, fn in voices]
        for i, f in enumerate(futures): results[i] = f.result()
    new = [{"role": "user", "content": text}]
    for i, (name, ans, err) in enumerate(results):
        if err: note_error("chat", err); send_alert(f"💬 {name}\n⚠️ {err}")
        else:
            kb = inline([[("🧹 Clear", "chat:new")]]) if i == len(voices) - 1 else None
            send_alert(f"💬 {name}\n{ans[:3500]}", kb)
            new.append({"role": "assistant", "content": f"[{name}] {ans[:1200]}"})
    STATE["chat"] = (STATE["chat"] + new)[-12:]

# ---------------- COMMANDS ----------------
BUTTONS = {"💼 portfolio": "/portfolio", "🔎 markets": "/markets", "💬 chat": "/chat", "⚙️ system": "/system"}

def handle_command(txt):
    global BOT_PAUSED
    raw = txt.strip(); low = raw.lower(); low = BUTTONS.get(low, low); cmd, _, arg = low.partition(" ")

    if cmd == "/start": ensure_keyboard(True); show_portfolio()
    elif cmd in ("/portfolio", "/holdings", "/status"): show_portfolio()
    elif cmd == "/markets": show_markets(0)
    elif cmd == "/system": system_panel()
    elif cmd == "/momentum": show(momentum_text(), momentum_kb())
    elif cmd == "/chat":
        if STATE.get("chat_mode"): STATE["chat_mode"] = False; send_alert("🚪 Left chat room.")
        else: STATE["chat_mode"] = True; send_alert("💬 CHAT ROOM — you're in.\nPress 💬 Chat again to leave.")
    elif cmd in ("/newchat", "/clearchat"): clear_chat()
    elif cmd == "/stats": send_alert(stats_text())
    elif cmd == "/gates": send_alert(gates_text())
    elif cmd == "/audit": run_audit()
    elif cmd == "/balance":
        try: send_alert(f"💰 Free USDT: ${exchange.fetch_balance()['free'].get('USDT', 0):.2f}")
        except Exception as e: send_alert(f"❌ {str(e)[:150]}")
    elif cmd == "/pause": BOT_PAUSED = True; send_alert("⏸ Paused.")
    elif cmd == "/resume": BOT_PAUSED = False; STATE["breaker"] = False; STATE["errors"] = []; send_alert("▶️ Resumed.")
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
        if len(parts) < 1: send_alert("Usage: /buy COIN"); return
        sym = f"{parts[0]}/USDT"
        if sym not in exchange.markets: send_alert(f"No {sym} market."); return
        try:
            t = exchange.fetch_ticker(sym)
            ok, fails, rsi = gate_check(sym, t)
            if not ok: send_alert(f"🚫 BOT BLOCKED BUY for {sym}:\n- " + "\n- ".join(fails)); return
            decision, reason = ask_ai(sym, t['percentage'], t['quoteVolume'], rsi)
            if decision == "SKIP": send_alert(f"🧠 AI BLOCKED BUY for {sym}:\n{reason}"); return
            if open_trade(sym, t['percentage'], rsi, reason): send_alert(f"✅ JOINT BUY EXECUTED for {sym}")
        except Exception as e: send_alert(f"❌ Manual buy error: {e}")
    elif not raw.startswith("/") and len(raw) >= 2:
        if STATE.get("chat_mode"):
            _L.ctx = "chat"; chat_room(raw)
        else:
            base = raw.strip().upper()
            if 2 <= len(base) <= 10 and base.isalnum() and base not in STABLES and f"{base}/USDT" in exchange.markets:
                send_alert(analyze_coin(f"{base}/USDT"))
            else:
                send_alert("Not in chat room. Type a coin name (e.g. SOL) or press 💬 Chat.")
    else: send_alert("Unknown command.")

DISPLAY_CB = ("mk:", "mkr:", "pf:", "sys:panel", "sys:status", "analyze:", "moms", "pg:")

def _claim_display(mid):
    # only a tap on the real output-layer message may edit it; stale older ones are deleted
    if not mid: return None
    mid = int(mid)
    if str(mid) in (str(kv_get("alert_mid")), str(kv_get("kb_mid"))) or mid in set(_ids_get("chat_ids")): return None
    cur = kv_get("disp_mid")
    if not cur: kv_set("disp_mid", mid); return mid
    if str(mid) == str(cur): return mid
    tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": mid}, quiet=True)
    return None

def _slow_cb(data):
    return data in ("pf:r", "sys:status") or data.startswith(("mkr:", "analyze:")) or (data == "mk:4" and not STATE.get("momentum"))

def handle_callback(data, mid=None):
    use = _claim_display(mid) if data.startswith(DISPLAY_CB) else None
    if data.startswith(DISPLAY_CB) and _slow_cb(data): _loading(use)
    if data in ("pf:r", "sys:status"): _TICKS["t"] = 0
    if data.startswith("mk:") or data.startswith("mkr:"):
        try: n = int(data.split(":")[1])
        except Exception: n = 0
        show_markets(n, use, force=data.startswith("mkr:"))
    elif data.startswith("pg:"):
        pg = STATE.get("pg")
        if pg:
            try: i = int(data[3:])
            except Exception: i = 0
            show(pg["text"], pg["kb"], None, use, page=i)
    elif data in ("pf:r", "sys:status"): show_portfolio(use)
    elif data == "sys:panel": system_panel(use)
    elif data == "sys:pause": handle_command("/pause")
    elif data == "sys:resume": handle_command("/resume")
    elif data == "sys:stats": handle_command("/stats")
    elif data == "sys:break": handle_command("/break")
    elif data == "sys:audit": _loading(); handle_command("/audit")
    elif data == "sys:gates": handle_command("/gates")
    elif data == "sys:chat": handle_command("/chat")
    elif data.startswith("analyze:"):
        base = data.split(":", 1)[1].upper()
        sym = f"{base}/USDT"
        momo = next((r for r in (STATE.get("momentum") or []) if r["sym"] == sym), None)
        if momo: show(analyze_coin_momentum(momo), inline([[("🔙 Buy list", "mk:4"), ("💼 Portfolio", "pf:r")]]), None, use)
        elif sym in exchange.markets:
            show(analyze_coin(sym), inline([[("🔙 Buy list", "mk:4"), ("💼 Portfolio", "pf:r")]]), None, use)
    elif data == "moms": show(momentum_text(), momentum_kb(), None, use)
    elif data == "chat:new": clear_chat()
    elif data == "al:clear":
        kv_set("alert_ring", "[]")
        if mid: tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(mid), "text": "🔔 ALERTS\nCleared."}, quiet=True)

SLOW_CMDS = ("/portfolio", "/holdings", "/status", "/audit", "/momentum")

def _run_cmd_bg(text, mid=None):
    _L.ctx = "out"
    try:
        low = text.strip().lower(); is_cmd = low.startswith("/") or low in BUTTONS
        if mid:
            if STATE.get("chat_mode") and not is_cmd and len(low) >= 2: track_chat(mid)   # your chat text: deleted by Clear chat
            else: tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(mid)}, quiet=True)   # commands/menu taps vanish
        if BUTTONS.get(low, low).partition(" ")[0] in SLOW_CMDS and kv_get("disp_mid"): _loading()
        handle_command(text)
    except Exception as e: log(f"bg cmd err: {e}")
    finally: _L.ctx = None

def _run_cb_bg(data, mid, cbid=None):
    if cbid: tg_api("answerCallbackQuery", {"callback_query_id": cbid}, quiet=True)   # stops the spinner at once
    _L.ctx = "out"
    try: handle_callback(data, mid)
    except Exception as e: log(f"bg cb err: {e}")
    finally: _L.ctx = None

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
                if cb:
                    chat_id = str((cb.get("message") or {}).get("chat", {}).get("id", ""))
                    if chat_id == TG_CHAT_ID:
                        threading.Thread(target=_run_cb_bg, args=(cb.get("data", ""), (cb.get("message") or {}).get("message_id"), cb["id"]), daemon=True).start()
                    continue
                m = upd.get("message") or {}
                if str(m.get("chat", {}).get("id", "")) != TG_CHAT_ID: continue
                if m.get("text"):
                    threading.Thread(target=_run_cmd_bg, args=(m["text"], m.get("message_id")), daemon=True).start()
        except Exception as e:
            log(f"TG Listener ERR: {e}"); time.sleep(5)

def analyze_coin(sym):
    try: t = exchange.fetch_ticker(sym)
    except Exception as e: return f"❌ {sym}: {str(e)[:100]}"
    ok, fails, rsi = gate_check(sym, t)
    bot_verdict = "✅ PASS" if ok else "🚫 BLOCKED"
    bot_reason = "All rules passed" if ok else "; ".join(fails)
    ai_verdict = "Not called (Bot blocked)"; ai_reason = "Bot rules failed"
    if ok and GROQ_KEY:
        dec, ai_reason = ask_ai(sym, t['percentage'], t['quoteVolume'], rsi)
        ai_verdict = f"{'✅ BUY' if dec=='BUY' else '⛔ SKIP'}"
    joint = "🚫 NO TRADE"
    if ok and ai_verdict == "✅ BUY": joint = "🏆 JOINT BUY"
    elif ok and ai_verdict == "⛔ SKIP": joint = "⚠️ BOT PASS, AI SKIP"
    return (f"🔍 {sym} — PULLBACK ANALYSIS\n━━━━━━━━━━━━━━━━━\n"
            f"🤖 Bot: {bot_verdict}\n   {bot_reason}\n"
            f"🧠 AI: {ai_verdict}\n   {ai_reason}\n"
            f"🏆 Verdict: {joint}\n━━━━━━━━━━━━━━━━━\n"
            f"Price ${t.get('last', 0):.6g} | 24h {t.get('percentage', 0):+.1f}% | RSI {rsi if rsi is not None else 'N/A'}")

# ---------------- MAIN ENGINE ----------------
def run_bot():
    init_db(); exchange.load_markets()
    if SELL_LEFTOVERS: sell_existing_coins()
    elif ADOPT_UNTRACKED: adopt_untracked()
    if STARTUP_CLEAN and not kv_get("disp_mid") and not kv_get("alert_mid"):
        try: sweep_chat()
        except Exception as e: log(f"startup sweep err {e}")
    ensure_keyboard(); send_alert("🚀 Bot started."); last_scan = 0
    last_audit = time.time() - AUDIT_SECONDS + min(60, AUDIT_SECONDS)   # first self-audit one minute after start
    while True:
        STATE["hb_engine"] = time.time()
        try:
            with LOCK:
                manage_positions(); verify_stops()
                if AUDIT_SECONDS and time.time() - last_audit >= AUDIT_SECONDS:
                    last_audit = time.time(); audit_and_heal()   # self-audit and repair on a timer
                if time.time() - last_scan >= SCAN_SECONDS:
                    last_scan = time.time()
                    scan_and_buy()               # pullback (BTC gated)
                    momentum_scan()              # refresh momentum cache
                    scan_and_buy_momentum()      # momentum (RS gated, BTC optional)
        except Exception as e: log(f"Loop Error: {e}")
        time.sleep(LOOP_SECONDS)

def supervisor():
    th = {"engine": threading.Thread(target=run_bot, daemon=True), "telegram": threading.Thread(target=listen_telegram, daemon=True)}
    for t in th.values(): t.start()
    fn = {"engine": run_bot, "telegram": listen_telegram}
    while True:
        time.sleep(30)
        for name in list(th):
            if not th[name].is_alive():
                send_alert(f"🩺 {name} thread died; restarted."); log(f"restarting {name}")
                th[name] = threading.Thread(target=fn[name], daemon=True); th[name].start()
        if HANG_RESTART and time.time() - STATE["hb_engine"] > 600:
            send_alert("🩺 Trading loop hung 10 min; restarting service.")
            time.sleep(2); os._exit(1)

@app.route('/')
def home(): return "Sniper Bot is running 24/7!"

if __name__ == "__main__":
    log("=== STARTING APP ===")
    prepare_telegram_polling()
    threading.Thread(target=supervisor, daemon=True).start()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))
