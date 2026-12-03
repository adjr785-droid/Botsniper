import os, re, json, math, html, time, sqlite3, requests, ccxt, threading
from flask import Flask

# ---------------- CONFIGURATION (environment) ----------------
API_KEY = os.getenv("BITGET_API_KEY")
API_SECRET = os.getenv("BITGET_API_SECRET")
API_PASSPHRASE = os.getenv("BITGET_API_PASSPHRASE")
TG_TOKEN = os.getenv("TG_TOKEN")
TG_CHAT_ID = str(os.getenv("TG_CHAT_ID", "")).strip()
GROQ_KEY = os.getenv("GROQ_API_KEY")
DB_PATH = os.getenv("DB_PATH", "sniper.db")                       # point to a Render persistent disk to keep trades across restarts
SELL_LEFTOVERS = os.getenv("SELL_LEFTOVERS", "0") == "1"          # 1 = explicitly sell coins already in the account at start
ADOPT_UNTRACKED = os.getenv("ADOPT_UNTRACKED", "1") == "1"        # 0 = ignore coins the bot does not track
EXCLUDE_COINS = {c.strip().upper() for c in os.getenv("EXCLUDE_COINS", "BGB").split(",") if c.strip()}   # never sold or managed

# ---------------- STRATEGY: small steady gains, strict loss control ----------------
MIN_TRADE_USDT = 5.0            # trades come in steps of 5 USDT (5, 10, 15 ...)
STEP_USDT = 5.0
MIN_ORDER_USDT = 1.02           # smallest order the bot will place: leftover funds between 1.02 and 5 USDT are traded too
RISK_PER_TRADE_PCT = 0.5        # lose at most ~0.5% of the account if the stop is hit
MAX_TRADE_PCT_OF_EQUITY = 20.0  # one trade never uses more than 20% of the account
MAX_OPEN_POSITIONS = 3
STOP_LOSS_PCT = 1.5             # stop below entry (also placed on the exchange)
TP1_PCT = 2.5                   # take half the position at +2.5%
TP1_SELL_FRACTION = 0.5
TRAIL_PCT = 1.0                 # after the first take-profit: trail the rest 1% under the peak (never below breakeven)
DAILY_LOSS_LIMIT_PCT = 2.0      # stop opening trades for the day after losing 2% of the account
MIN_24H, MAX_24H = 1.5, 25.0    # 24H Change window (no chasing big spikes)
MIN_VOLUME_USDT = 5_000_000
RSI_MIN, RSI_MAX = 45.0, 68.0   # 1h RSI (Wilder)
MAX_EXTENSION_PCT = 3.0         # price at most 3% above the 10-candle average (buy pullbacks, not tops)
LOOP_SECONDS = 20               # position check interval
SCAN_SECONDS = 60               # market scan interval
GEMINI_KEY = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
HOURLY_BALANCE = os.getenv("HOURLY_BALANCE", "1") == "1"      # hourly balance message
BTC_RSI_MIN = 45.0              # BTC safety filter: no new buys while BTC 1h RSI is below this ...
BTC_DROP_1H_PCT = 1.5           # ... or BTC fell more than this % in the last hour
BREAKER_ERRORS, BREAKER_WINDOW = 5, 600     # circuit breaker: 5 errors in 10 minutes pauses buying
KEYBOARD = {"keyboard": [["💼 Portfolio", "🔎 Markets"], ["💬 Chat", "⚙️ System"]], "resize_keyboard": True, "is_persistent": True}
GATE_MAX_SPREAD_PCT = 0.3       # gate: bid/ask spread at most 0.3%
GATE_MAX_15M_PCT = 4.0          # gate: not a vertical spike (more than +4% in the last 15 minutes)
REBUY_COOLDOWN_HOURS = 6        # gate: no re-buy of a coin that just stopped us out
AUDIT_SECONDS = 300             # self-audit every 5 minutes
HANG_RESTART = os.getenv("HANG_RESTART", "1") == "1"   # restart the process if the engine hangs for 10 minutes (Render restarts it)
STABLES = {'USDT', 'USDC', 'DAI', 'FDUSD', 'TUSD', 'USDD', 'USDE'}

# ---------------- MOMENTUM SCREENER (advise-only, never trades) ----------------
MOMENTUM_SCAN_SECONDS   = 900        # internal scan every 15 min
MOMENTUM_STABLE_SCANS   = 2          # post only after BUY-ADVICE held 2 scans (~30 min)
MOMENTUM_TOP_N          = 5          # coins shown in /momentum
MOMENTUM_MIN_VOLUME     = 20_000_000 # hard reject below $20M 24h volume (fakes live here)
MOMENTUM_MIN_SCORE      = 60         # momentum floor for BUY-ADVICE
MOMENTUM_MAX_FAKE_RISK  = 40         # fake-pump risk ceiling for BUY-ADVICE
MOMENTUM_MAX_CANDIDATES = 40         # OHLCV-call cap before scoring

exchange = ccxt.bitget({
    'apiKey': API_KEY, 'secret': API_SECRET, 'password': API_PASSPHRASE,
    'enableRateLimit': True,
    'options': {'createMarketBuyOrderRequiresPrice': False}      # Bitget: a market buy takes the USDT amount
})
app = Flask(__name__)
BOT_PAUSED = False
PENDING = {"action": None, "t": 0}
STATE = {"gates": [], "gate_fails": {}, "audit_open": {}, "hb_engine": time.time(), "hb_tg": time.time(), "last_audit": 0, "chat": [], "btc_blocked": None, "errors": [], "rl": [], "breaker": False, "best": None, "last_stop_check": 0, "chat_mode": False}
STATE.update({"momentum": [], "momentum_streak": {}, "momentum_missed": {}, "momentum_posted": set(), "momentum_last_scan": 0})
LOCK = threading.RLock()

def log(*a): print(*a, flush=True)

_L = threading.local()          # ctx: "out" while answering a tap/command, "chat" inside the chat room, None for the engine (alerts)
ALERT_KEEP = 6                  # the alerts layer shows the last 6 alerts in ONE message

def raw_send(msg, kb=None, mode=None):
    if not TG_TOKEN or not TG_CHAT_ID: return None
    body = {"chat_id": TG_CHAT_ID, "text": str(msg)[:4000]}
    if kb: body["reply_markup"] = kb
    if mode: body["parse_mode"] = mode
    r = tg_api("sendMessage", body)
    return (r.get("result") or {}).get("message_id") if r.get("ok") else None

def nav_kb(): return inline([[("💼 Portfolio", "pf:r"), ("🔎 Markets", "mk:0"), ("⚙️ System", "sys:panel")]])

def alert_layer(msg, kb=None):
    """LAYER 1 (alerts): ONE message holding the last alerts. A new alert is sent fresh (so the phone rings) and the previous alerts message is deleted automatically."""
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
        if old: tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)})

def send_alert(msg, kb=None, mode=None, layer=None):
    """Routes every message to a layer: alerts (engine events), output (answers to taps/commands, edited in place) or chat (the chat room)."""
    ctx = getattr(_L, "ctx", None)
    layer = layer or ("chat" if ctx == "chat" else "out" if ctx == "out" else "alert")
    if layer == "chat": raw_send(msg, kb, mode)
    elif layer == "out": show(msg, None if (kb and "keyboard" in kb) else (kb or nav_kb()), mode)
    else: alert_layer(msg, kb)

def ensure_keyboard(force=False):
    """The bottom buttons: one small permanent message carries them."""
    if kv_get("kb_mid") and not force: return
    old = kv_get("kb_mid"); mid = raw_send("⌨️ Menu", KEYBOARD)
    if mid:
        kv_set("kb_mid", mid)
        if old: tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": int(old)})

def note_error(kind, e=None):
    """Circuit breaker + rate-limit monitor: 5 real errors in 10 minutes pause new buying (stops keep working)."""
    now = time.time(); msg = str(e or "")
    if "429" in msg or "rate limit" in msg.lower() or "too many" in msg.lower():
        STATE["rl"] = [x for x in STATE["rl"] if now - x < 3600] + [now]; return
    STATE["errors"] = [x for x in STATE["errors"] if now - x < BREAKER_WINDOW] + [now]
    if len(STATE["errors"]) >= BREAKER_ERRORS and not STATE["breaker"]:
        STATE["breaker"] = True; global BOT_PAUSED; BOT_PAUSED = True
        send_alert(f"🛑 CIRCUIT BREAKER: {BREAKER_ERRORS} errors in 10 minutes (last: {kind}). New buying is paused; stops still work. Send /resume when fixed.", layer="alert")

def tg_api(method, body):
    if not TG_TOKEN: return {}
    try:
        r = requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/{method}", json=body, timeout=10)
        try: data = r.json()
        except Exception: data = {}
        if not r.ok or not data.get("ok"):
            log(f"TG {method} FAILED HTTP {r.status_code}: {data.get('description', r.text[:250])}")
        return data
    except Exception as e:
        log(f"TG {method} ERR: {e}")
        return {}

def prepare_telegram_polling():
    """Long polling cannot run while a webhook is active; remove it before starting the listener."""
    if not TG_TOKEN: return
    r = tg_api("deleteWebhook", {"drop_pending_updates": False})
    if r.get("ok"): log("Telegram webhook cleared; long polling enabled.")
    else: log("Telegram webhook setup could not be verified; check the Telegram API log above.")

def show(text, kb=None, mode=None, mid=None):
    """THE FIXED DISPLAY: one message that is edited in place (Portfolio, Markets pages, System) instead of a new message every time."""
    mid = mid or kv_get("disp_mid")
    body = {"chat_id": TG_CHAT_ID, "text": str(text)[:4000]}
    if kb: body["reply_markup"] = kb
    if mode: body["parse_mode"] = mode
    if mid:
        r = tg_api("editMessageText", {**body, "message_id": int(mid)})
        if r.get("ok") or "not modified" in str(r.get("description", "")): return
    r = tg_api("sendMessage", body)
    if r.get("ok"): kv_set("disp_mid", r["result"]["message_id"])

def inline(rows): return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in r] for r in rows]}

# ---------------- DATABASE (same table the dashboard reads) ----------------
def conn():
    c = sqlite3.connect(DB_PATH); c.row_factory = sqlite3.Row; return c

def init_db():
    c = conn()
    c.execute('''CREATE TABLE IF NOT EXISTS positions (symbol TEXT PRIMARY KEY, entry_price REAL, quantity REAL, stop_loss REAL, peak_price REAL, opened_at INTEGER, tp1_done INTEGER DEFAULT 0)''')
    try: c.execute("ALTER TABLE positions ADD COLUMN tp1_done INTEGER DEFAULT 0")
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

def add_position(sym, entry, qty, sl):
    c = conn(); c.execute("INSERT OR REPLACE INTO positions (symbol,entry_price,quantity,stop_loss,peak_price,opened_at,tp1_done) VALUES (?,?,?,?,?,?,0)", (sym, entry, qty, sl, entry, int(time.time()))); c.commit(); c.close()

def update_position(sym, **kw):
    if not kw: return
    c = conn(); c.execute(f"UPDATE positions SET {','.join(k+'=?' for k in kw)} WHERE symbol=?", (*kw.values(), sym)); c.commit(); c.close()

def remove_position(sym, reason=""):
    c = conn(); c.execute("DELETE FROM positions WHERE symbol=?", (sym,)); c.commit(); c.close()

def today(): return time.strftime("%Y-%m-%d", time.gmtime())

def equity():
    """Value the whole spot wallet, not only bot-tracked positions; fail closed if material holdings cannot be valued."""
    try:
        bal = exchange.fetch_balance()
        totals = bal.get('total') or {}
        eq = float(totals.get('USDT', 0) or 0)
        for coin, amount in totals.items():
            amount = float(amount or 0)
            coin = str(coin).upper()
            if amount <= 0 or coin == 'USDT': continue
            if coin in STABLES:
                eq += amount
                continue
            sym = f"{coin}/USDT"
            if sym not in exchange.markets:
                raise ValueError(f"Cannot value wallet holding {coin}: no USDT market")
            ticker = exchange.fetch_ticker(sym)
            price = ticker.get('last')
            if not price or float(price) <= 0:
                raise ValueError(f"Cannot value wallet holding {coin}: price unavailable")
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

def check_setup(sym):
    """Uptrend (price > MA5 > MA10), RSI window, and not stretched: a pullback entry in a rising coin."""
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
    """Market safety: BTC 1h RSI at least BTC_RSI_MIN and no sharp 1h drop. Alerts when the state changes."""
    try:
        closes = [x[4] for x in exchange.fetch_ohlcv('BTC/USDT', '1h', limit=60)]
        rsi = rsi_wilder(closes); drop = (closes[-1] / closes[-2] - 1) * 100
        ok = rsi is not None and rsi >= BTC_RSI_MIN and drop > -BTC_DROP_1H_PCT
        prev = STATE["btc_blocked"]
        if prev is not None and prev == ok: send_alert(f"₿ BTC filter {'cleared: buying allowed' if ok else 'ON: new buying blocked'} (RSI {rsi:.0f}, 1h {drop:+.1f}%)")
        STATE["btc_blocked"] = not ok; STATE["btc"] = (rsi, drop); return ok
    except Exception as e:
        note_error("btc", e)
        if STATE.get("btc_blocked") is not True:
            send_alert("⚠️ BTC safety data unavailable; new buying is blocked until the market check succeeds.")
        STATE["btc_blocked"] = True
        STATE["btc"] = None
        return False

def ask_ai(symbol, change, volume, rsi):
    """Second opinion. Only an explicit 'DECISION: BUY' counts; anything unclear is SKIP. No key = rules only."""
    if not GROQ_KEY: return "BUY", "No AI key (rules only)"
    prompt = (f"Coin: {symbol}. 24h change: {change:.1f}%. Volume: ${volume/1e6:.1f}M. 1h RSI: {rsi:.1f}. "
              "The coin is in a short-term uptrend and not stretched. Is a small long trade (target +2.5%, stop -1.5%) reasonable, or is this a pump-and-dump? "
              "Reply EXACTLY as:\nDECISION: BUY or SKIP\nREASON: one short sentence")
    try:
        r = requests.post("https://api.groq.com/openai/v1/chat/completions",
            headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
            json={"model": "llama-3.3-70b-versatile", "messages": [{"role": "user", "content": prompt}], "temperature": 0.2}, timeout=12)
        text = r.json()['choices'][0]['message']['content']
        m = re.search(r'DECISION:\s*\**\s*(BUY|SKIP)', text.upper())
        reason = text.split("REASON:")[-1].strip() if "REASON:" in text.upper() else "No reason"
        return (m.group(1) if m else "SKIP"), reason
    except Exception as e:
        log(f"AI ERR: {e}"); return "SKIP", "AI unavailable"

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
    """Sell up to qty of what is actually free. Returns (avg_price, filled) or (None, 0)."""
    cancel_orders(sym); time.sleep(0.7)
    coin = sym.split('/')[0]
    free = float(exchange.fetch_balance()['free'].get(coin, 0) or 0)
    q = float(exchange.amount_to_precision(sym, min(qty, free)))
    if q <= 0: return None, 0.0
    o = exchange.create_market_sell_order(sym, q)
    px, filled, _ = fill_info(o, sym, q)
    return px, filled

def position_size():
    """Size within both the calculated risk budget and available USDT; never force a minimum that exceeds the risk cap."""
    eq = equity()
    if eq <= 0: return 0.0
    free = math.floor(float(exchange.fetch_balance()['free'].get('USDT', 0) or 0) * 100) / 100
    if free < MIN_ORDER_USDT: return 0.0
    target = min((eq * RISK_PER_TRADE_PCT / 100) / (STOP_LOSS_PCT / 100), eq * MAX_TRADE_PCT_OF_EQUITY / 100)
    budget = min(target, free)
    if budget < MIN_ORDER_USDT: return 0.0
    spend = math.floor(budget / STEP_USDT) * STEP_USDT if budget >= STEP_USDT else budget
    return round(spend, 2) if spend >= MIN_ORDER_USDT else 0.0

def open_trade(sym, chg, rsi, reason):
    spend = position_size()
    if spend < MIN_ORDER_USDT: log(f"Not enough USDT (need {MIN_ORDER_USDT})"); return False
    o = exchange.create_market_buy_order(sym, spend)
    px, filled, fee = fill_info(o, sym, spend / exchange.fetch_ticker(sym)['last'])
    qty = max(0.0, filled - fee)
    sl = px * (1 - STOP_LOSS_PCT / 100)
    add_position(sym, px, qty, sl)
    sid = place_stop(sym, qty, sl); time.sleep(1); sid = sid and stop_open(sym)
    send_alert(f"🟢 BUY {sym}\nSpent ${spend:.2f} @ {px:.6g}\n24H {chg:+.1f}% | RSI {rsi:.0f}\nStop {sl:.6g} ({'verified on exchange' if sid else 'NOT confirmed on exchange, bot watching'}) | Target +{TP1_PCT}%\n🧠 {reason}", layer="alert")
    return True

# ---------------- VERIFIED EXCHANGE STOP ----------------
def stop_open(sym):
    """True only if a sell trigger order for this coin is really open on the exchange (not just 'sent')."""
    try: return any(o.get('side') == 'sell' for o in exchange.fetch_open_orders(sym, params={'trigger': True}))
    except Exception as e: note_error("stop check", e); return None

def ensure_stop(p):
    """Place the stop when missing and VERIFY it is open. Alerts if it cannot be confirmed."""
    sym = p['symbol']
    if p['quantity'] * p['stop_loss'] < 1.05: return None             # too small for an exchange stop: the bot watches it
    st = stop_open(sym)
    if st is None or st: return st
    for _ in range(3):
        place_stop(sym, p['quantity'], p['stop_loss']); time.sleep(1)
        if stop_open(sym): send_alert(f"🛡 Stop re-placed and verified: {sym} @ {p['stop_loss']:.6g}"); return True
    send_alert(f"⚠️ NO EXCHANGE STOP on {sym}! The bot still watches it, but the stop is not on Bitget."); return False

def verify_stops():
    if time.time() - STATE["last_stop_check"] < 60: return
    STATE["last_stop_check"] = time.time()
    for p in get_positions(): ensure_stop(p)

# ---------------- MANAGE OPEN POSITIONS ----------------
def exit_position(p, price, why, qty=None):
    sym = p['symbol']; q = qty if qty else p['quantity']
    px, filled = market_sell(sym, q)
    if px is None:
        send_alert(f"⚠️ SELL NOT CONFIRMED for {sym}; position remains tracked and will be checked again.", layer="alert")
        return
    pnl = (px - p['entry_price']) * filled; record_pnl(pnl); log_trade(sym, p['entry_price'], px, filled, pnl, why)
    if pnl < 0 and why.startswith("STOP"): kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600)
    if qty and qty < p['quantity'] - 1e-12: update_position(sym, quantity=p['quantity'] - filled)
    else: remove_position(sym, why)
    send_alert(f"{'🟢' if pnl >= 0 else '🔴'} {why} {sym} @ {px:.6g}\nPnL: ${pnl:.2f}", layer="alert")

def manage_positions():
    pos = get_positions()
    if not pos: return
    try: totals = exchange.fetch_balance().get('total', {})
    except Exception as e: log(f"balance err {e}"); totals = None
    for p in pos:
        sym = p['symbol']
        try:
            price = exchange.fetch_ticker(sym)['last']; coin = sym.split('/')[0]
            if totals is not None and float(totals.get(coin, 0) or 0) * price < 1.0:      # sold by the exchange stop
                pnl = (p['stop_loss'] - p['entry_price']) * p['quantity']; record_pnl(pnl); log_trade(sym, p['entry_price'], p['stop_loss'], p['quantity'], pnl, "exchange stop"); kv_set("cd:" + sym, time.time() + REBUY_COOLDOWN_HOURS * 3600) if pnl < 0 else None; remove_position(sym, "exchange stop")
                send_alert(f"🔴 STOP HIT {sym} (exchange order)\nPnL about ${pnl:.2f}", layer="alert"); continue
            peak = max(p['peak_price'] or p['entry_price'], price)
            if peak != p['peak_price']: update_position(sym, peak_price=peak)
            if not p['tp1_done']:
                if price <= p['stop_loss']: exit_position(p, price, "STOP")
                elif price >= p['entry_price'] * (1 + TP1_PCT / 100) and p['quantity'] * price * min(TP1_SELL_FRACTION, 1 - TP1_SELL_FRACTION) < 1.05:
                    exit_position(p, price, f"TAKE PROFIT +{TP1_PCT}% (small position, all)")
                elif price >= p['entry_price'] * (1 + TP1_PCT / 100):
                    qty = p['quantity'] * TP1_SELL_FRACTION
                    exit_position(p, price, f"TAKE PROFIT +{TP1_PCT}% (half)", qty=qty)
                    left = [x for x in get_positions() if x['symbol'] == sym]
                    if left:
                        be = p['entry_price'] * 1.002                       # rest is protected at breakeven
                        update_position(sym, tp1_done=1, stop_loss=be); place_stop(sym, left[0]['quantity'], be)
            else:
                trail = max(p['stop_loss'], peak * (1 - TRAIL_PCT / 100))
                if price <= trail: exit_position(p, price, "TRAILING EXIT")
        except Exception as e: log(f"Manage error {sym}: {e}"); note_error("manage", e)

# ---------------- THE GATE: every check must pass, missing data = no buy ----------------
def cooldown_left(sym):
    try: return max(0.0, float(kv_get("cd:" + sym, 0) or 0) - time.time())
    except Exception: return 0.0

def gain_15m(sym):
    c = [x[4] for x in exchange.fetch_ohlcv(sym, '5m', limit=6)]
    return (c[-1] / c[-4] - 1) * 100 if len(c) >= 4 else None

def gate_check(sym, t):
    """Returns (passed, reasons_failed, rsi). Fail-closed: any missing data fails the gate."""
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
        if cooldown_left(sym) > 0: fails.append("cooling down after a stop-out")
        if not fails:                                   # candle checks only for coins that passed the cheap ones
            ok, rsi, ext = check_setup(sym)
            if rsi is None: fails.append("no candle data")
            elif not ok:
                if not (RSI_MIN <= rsi <= RSI_MAX): fails.append(f"RSI {rsi:.0f} outside {RSI_MIN:.0f}-{RSI_MAX:.0f}")
                if ext is not None and ext > MAX_EXTENSION_PCT: fails.append(f"stretched {ext:.1f}% above MA10")
                if not any("RSI" in f or "stretched" in f for f in fails): fails.append("trend gate: not price > MA5 > MA10")
            g = gain_15m(sym)
            if g is None: fails.append("no 15m data")
            elif g > GATE_MAX_15M_PCT: fails.append(f"vertical spike +{g:.1f}% in 15m")
    except Exception as e:
        fails.append(f"gate error: {str(e)[:60]}"); note_error("gate", e)
    return (not fails), fails, rsi

# ---------------- SCAN FOR NEW TRADES ----------------
def scan_and_buy():
    if not trading_allowed() or len(get_positions()) >= MAX_OPEN_POSITIONS or not btc_ok(): return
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
        for f in fails: k = " ".join(f.split(" ")[:2]); STATE["gate_fails"][k] = STATE["gate_fails"].get(k, 0) + 1
        if not ok: continue
        chg, vol = t['percentage'], t['quoteVolume']
        STATE["best"] = (sym, chg, rsi, time.time())
        decision, reason = ask_ai(sym, chg, vol, rsi)
        if decision == "BUY":
            try:
                if open_trade(sym, chg, rsi, reason): return
            except Exception as e: log(f"Buy error {sym}: {e}"); note_error("buy", e)

def gates_text():
    g = STATE["gates"]
    if not g: return "🚦 GATES\nNo scan yet (or buying is paused/blocked)."
    out = ["🚦 GATES (last scan)", "A coin must pass: 24H Change, volume, spread, cooldown, trend (price>MA5>MA10), RSI, not stretched, no spike, BTC filter, then the AI check.", ""]
    for sym, ok, fails in g: out.append(f"{'✅' if ok else '⛔'} {sym.split('/')[0]}: " + ("passed" if ok else "; ".join(fails)))
    bt = STATE.get("btc")
    if bt: out += ["", f"₿ BTC RSI {bt[0]:.0f} | 1h {bt[1]:+.1f}% | {'BLOCKING' if STATE['btc_blocked'] else 'ok'}"]
    return "\n".join(out)

# ---------------- EXISTING COINS ----------------
def held_coins():
    out = []
    totals = exchange.fetch_balance().get('total', {})
    for coin, amount in totals.items():
        if not amount or amount <= 0 or coin in STABLES or coin.upper() in EXCLUDE_COINS: continue
        sym = f"{coin}/USDT"
        if sym not in exchange.markets: continue
        try: price = exchange.fetch_ticker(sym)['last']
        except Exception: continue
        if amount * price >= 1.0: out.append((sym, coin, float(amount), price))
    return out

def sell_existing_coins():
    log("Selling coins already in the account...")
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
        if not sold and not failed: send_alert("No coins to sell.")
    except Exception as e: send_alert(f"⚠️ Sell error: {str(e)[:100]}")

def adopt_untracked():
    """Coins held but not tracked (e.g. after a restart wiped the database) get a real entry price from trade history and a stop."""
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
            add_position(sym, entry, amount, sl); place_stop(sym, amount, sl); adopted.append(f"{coin}@{entry:.6g}")
        if adopted: send_alert("🔄 Now tracking with a stop: " + ", ".join(adopted), layer="alert")
    except Exception as e: log(f"adopt err {e}")

def sell_all_positions():
    n = 0
    for p in get_positions():
        try: exit_position(p, 0, "SELL ALL"); n += 1
        except Exception as e: log(f"sellall err {e}")
    send_alert(f"Done. Sold {n} tracked position(s).", layer="alert")

# ---------------- HOLDINGS / MARKETS SCREENS ----------------
def verdict(sym):
    """One word for a held coin: SELL when the trend broke (price below MA5 below MA10) or RSI is weak, else HOLD."""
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
    for sym, coin, amount, price in held_coins():
        val = amount * price; coins_val += val; p = pos.get(sym); v, rsi = verdict(sym)
        if p:
            pnl = (price - p['entry_price']) * amount
            l2 = f"{(price/p['entry_price']-1)*100:+.2f}% (${pnl:+.2f}) | Entry {p['entry_price']:.6g} | Stop {p['stop_loss']:.6g}"
        else: l2 = "Not tracked by the bot"
        lines += [f"{'🟢' if p and price >= p['entry_price'] else '⚪'} {coin} ${val:.2f}", l2, f"RSI {rsi:.0f} | ➜ {v}" if rsi is not None else f"➜ {v}", ""]
    d = daily_row()
    lines += [f"💰 Total ${free + coins_val:.2f} | Cash ${free:.2f} | Coins ${coins_val:.2f}", f"Today PnL ${d['pnl']:+.2f}"]
    rc = kv_get("reserve")
    if rc:
        try: lines.append(f"🛡 RESERVE {rc} ${float(bal['total'].get(rc, 0) or 0) * exchange.fetch_ticker(rc + '/USDT')['last']:.2f} (never traded by the bot)")
        except Exception: lines.append(f"🛡 RESERVE {rc}")
    b = STATE.get("best")
    if b and time.time() - b[3] < 900 and f"{b[0]}" not in pos: lines.append(f"{b[0].split('/')[0]} ➜ BUY")
    return "\n".join(lines)

def _px(p):
    return f"{p:,.2f}" if p >= 100 else (f"{p:.4f}" if p >= 0.1 else f"{p:.6f}")

def _table(title, rows):
    h = f"{'#':<2} {'Coin':<7} {'Price':>10} {'24H Change':>10} {'Vol':>6}"
    body = "\n".join(f"{i:<2} {r[0][:7]:<7} {_px(r[3]):>10} {r[1]:>+9.1f}% {('$%.0fM' % (r[2]/1e6)):>6}" for i, r in enumerate(rows, 1))
    return f"<b>{title}</b>\n<pre>{h}\n{body}</pre>"

MK_PAGES = ["Gainers", "Losers", "Gates", "BTC"]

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
    """One page of the Markets window: Gainers, Losers, Gates, BTC. Returns HTML."""
    n %= len(MK_PAGES)
    try:
        if n == 0: return "🔎 <b>MARKETS</b> · 1/4\n" + _table("📈 Gainers", sorted([r for r in market_rows(force) if r[1] > 0], key=lambda r: r[1], reverse=True)[:8])
        if n == 1: return "🔎 <b>MARKETS</b> · 2/4\n" + _table("📉 Losers", sorted([r for r in market_rows(force) if r[1] < 0], key=lambda r: r[1])[:8])
        if n == 2: return "🔎 <b>MARKETS</b> · 3/4\n<pre>" + html.escape(gates_text()) + "</pre>"
        bt = STATE.get("btc"); b = STATE.get("best")
        lines = ["🔎 <b>MARKETS</b> · 4/4", "<b>₿ BTC</b>"]
        lines.append(f"RSI {bt[0]:.0f} | 1h {bt[1]:+.1f}% | {'buying BLOCKED' if STATE['btc_blocked'] else 'buying allowed'}" if bt else "No BTC data yet.")
        if b and time.time() - b[3] < 900: lines.append(f"Best setup now: {b[0]} (24H {b[1]:+.1f}%, RSI {b[2]:.0f})")
        return "\n".join(lines)
    except Exception as e: return f"❌ Markets error: {html.escape(str(e)[:120])}"

def mk_kb(n):
    n %= len(MK_PAGES); p, q = (n - 1) % len(MK_PAGES), (n + 1) % len(MK_PAGES)
    return inline([[("◀ " + MK_PAGES[p], f"mk:{p}"), (f"{n+1}/{len(MK_PAGES)}", f"mk:{n}"), (MK_PAGES[q] + " ▶", f"mk:{q}")], [("🔄 Refresh", f"mkr:{n}")]])

def show_markets(n=0, mid=None, force=False): show(markets_page(n, force), mk_kb(n), "HTML", mid)

def show_portfolio(mid=None): show(holdings_text(), inline([[("🔄 Refresh", "pf:r"), ("⚙️ System", "sys:panel")]]), None, mid)

def stats_text():
    c = conn(); rows = [dict(r) for r in c.execute("SELECT * FROM trades")]; c.close()
    if not rows: return "📊 No closed trades yet."
    wins = [r for r in rows if r['pnl'] > 0]; tot = sum(r['pnl'] for r in rows); wk = sum(r['pnl'] for r in rows if time.time() - r['ts'] < 7 * 86400)
    return f"📊 STATS\nTrades {len(rows)} | Win rate {len(wins)/len(rows)*100:.0f}%\nTotal PnL ${tot:+.2f} | 7 days ${wk:+.2f}\nBest ${max(r['pnl'] for r in rows):+.2f} | Worst ${min(r['pnl'] for r in rows):+.2f}"

def system_text():
    d = daily_row(); now = time.time()
    return (f"⚙️ SYSTEM\nTrading: {'PAUSED' + (' (circuit breaker)' if STATE['breaker'] else '') if BOT_PAUSED else ('daily loss limit hit' if not trading_allowed() else 'active')}\n"
            f"BTC filter: {'BLOCKING' if STATE['btc_blocked'] else 'ok'}\nOpen {len(get_positions())}/{MAX_OPEN_POSITIONS} | Today PnL ${d['pnl']:+.2f}\n"
            f"Errors (10 min): {len([x for x in STATE['errors'] if now-x < BREAKER_WINDOW])} | Rate-limit hits (1 h): {len([x for x in STATE['rl'] if now-x < 3600])}\n"
            f"Reserve: {kv_get('reserve') or 'none'}")

def system_panel(mid=None):
    show(system_text(), inline([[("⏸ Pause", "sys:pause"), ("▶️ Resume", "sys:resume")], [("📊 Stats", "sys:stats"), ("📋 Status", "sys:status")], [("🩺 Audit", "sys:audit"), ("🚦 Gates", "sys:gates")], [("🛑 Break (sell all)", "sys:break")], [("💼 Portfolio", "pf:r"), ("🔎 Markets", "mk:0")]]), None, mid)

# ---------------- RESERVE + BREAK ----------------
def do_break():
    """Sell every position and held coin to USDT, move it into the reserve coin (if set), and pause trading."""
    global BOT_PAUSED
    BOT_PAUSED = True; sell_all_positions(); sell_existing_coins()
    rc = kv_get("reserve")
    if rc:
        try:
            usdt = float(exchange.fetch_balance()['free'].get('USDT', 0) or 0) * 0.99
            if usdt >= 5: exchange.create_market_buy_order(f"{rc}/USDT", round(usdt, 2)); send_alert(f"🛡 Moved ${usdt:.2f} into reserve {rc}.", layer="alert")
        except Exception as e: send_alert(f"⚠️ Reserve buy failed: {str(e)[:100]}")
    send_alert("🛑 BREAK on: everything sold, buying paused. /resume to trade again.", layer="alert")

def reserve_cmd(arg):
    arg = arg.strip().upper()
    if not arg: send_alert(f"🛡 Reserve: {kv_get('reserve') or 'none'}\n/reserve COIN sets it (e.g. /reserve BTC). /reserve none clears it. /reserve out sells it to USDT."); return
    if arg == "NONE": kv_set("reserve", ""); send_alert("Reserve cleared."); return
    if arg == "OUT":
        rc = kv_get("reserve")
        if rc:
            try:
                q = float(exchange.fetch_balance()['free'].get(rc, 0) or 0)
                if q > 0: exchange.create_market_sell_order(f"{rc}/USDT", float(exchange.amount_to_precision(f"{rc}/USDT", q))); send_alert(f"Reserve {rc} sold to USDT.")
            except Exception as e: send_alert(f"⚠️ {str(e)[:100]}")
        return
    if f"{arg}/USDT" not in exchange.markets: send_alert(f"No {arg}/USDT market."); return
    kv_set("reserve", arg); EXCLUDE_COINS.add(arg); send_alert(f"🛡 Reserve set to {arg}. The bot never trades it. /break moves everything into it.")

# ---------------- CHAT ROOM: three AIs ----------------
def chat_context():
    pos = get_positions(); lines = []
    for p in pos:
        try: px = exchange.fetch_ticker(p['symbol'])['last']; lines.append(f"{p['symbol']} entry {p['entry_price']:.6g} now {px:.6g} ({(px/p['entry_price']-1)*100:+.2f}%) stop {p['stop_loss']:.6g}")
        except Exception: lines.append(p['symbol'])
    bt = STATE.get("btc"); d = daily_row()
    return (f"Open positions: {'; '.join(lines) or 'none'}. Today PnL ${d['pnl']:+.2f}. BTC: " + (f"RSI {bt[0]:.0f}, 1h {bt[1]:+.1f}%, filter {'BLOCKING' if STATE['btc_blocked'] else 'ok'}" if bt else "n/a") +
            f". Rules: risk 0.5%/trade, stop {STOP_LOSS_PCT}%, first target +{TP1_PCT}%, trail {TRAIL_PCT}%.")

def groq_voice(model):
    def f(msgs):
        r = requests.post("https://api.groq.com/openai/v1/chat/completions", headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
                          json={"model": model, "messages": msgs, "temperature": 0.4, "max_tokens": 900}, timeout=40)
        if r.status_code == 429: raise RuntimeError("rate limit, try again shortly")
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
                              json={"system_instruction": {"parts": [{"text": sysm}]}, "contents": con, "generationConfig": {"temperature": 0.4, "maxOutputTokens": 900}}, timeout=40)
            if r.ok or r.status_code not in (429, 404, 400, 503): break
        if r.status_code == 429: raise RuntimeError("rate limit, try again shortly")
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
    if not voices: send_alert("No AI key set (GROQ_API_KEY / GEMINI_API_KEY)."); return
    system = ("You are the user's trading partner in a private chat room inside their Bitget bot, together with two other AIs. Answer briefly. For buy/sell/hold questions use: My lean (BUY/WAIT/HOLD/SELL + one line), For, Against. "
              "Use only the data given; say 'not in my data' otherwise; never promise profit; you are advisory only and cannot trade. Bot data: " + chat_context())
    msgs = [{"role": "system", "content": system}] + STATE["chat"][-10:] + [{"role": "user", "content": text}]
    new = [{"role": "user", "content": text}]
    for i, (name, fn) in enumerate(voices):
        try:
            ans = fn(msgs)
            if not ans: raise RuntimeError("empty answer")
            msgs.append({"role": "assistant", "content": f"[{name}] {ans[:1200]}"}); new.append(msgs[-1])
            send_alert(f"{name}\n{ans[:3500]}", inline([[("🗑 New chat", "chat:new")]]) if i == len(voices) - 1 else None)
        except Exception as e:
            note_error("chat", e); send_alert(f"{name}\n⚠️ {str(e)[:120]}")
    STATE["chat"] = (STATE["chat"] + new)[-12:]

# ---------------- DAILY SUMMARY + HOURLY BALANCE ----------------
def periodic_reports():
    now = time.gmtime()
    if now.tm_hour >= 22 and kv_get("summary_day") != today():
        kv_set("summary_day", today()); d = daily_row(); c = conn(); n = c.execute("SELECT COUNT(*), COALESCE(SUM(pnl),0) FROM trades WHERE ts>=?", (int(time.time()) - 86400,)).fetchone(); c.close()
        send_alert(f"🌙 DAILY SUMMARY {today()}\nTrades closed: {n[0]} | PnL ${n[1]:+.2f}\nOpen positions: {len(get_positions())}\n" + stats_text())
    if HOURLY_BALANCE and time.time() - float(kv_get("hour_t", 0) or 0) >= 3600:
        kv_set("hour_t", time.time()); d = daily_row(); send_alert(f"⏰ Hourly: equity ${equity():.2f} | today PnL ${d['pnl']:+.2f} | open {len(get_positions())}"); show_portfolio()

# ---------------- SYSTEM AUDIT + SELF-HEALING ----------------
def audit_system(heal=True):
    """Checks the whole bot. Heals what is safe to heal automatically; returns (issues, healed)."""
    issues, healed = {}, []
    # 1 exchange API
    price_of = {}
    try: exchange.fetch_ticker('BTC/USDT')
    except Exception as e: issues["api"] = f"Bitget API not reachable: {str(e)[:80]}"
    # 2 database health
    try:
        c = conn(); r = c.execute("PRAGMA integrity_check").fetchone()[0]; c.close()
        if r != "ok": issues["db"] = f"database integrity: {r[:60]}"
    except Exception as e:
        try: init_db(); healed.append("database tables re-created")
        except Exception: issues["db"] = f"database unreadable: {str(e)[:60]}"
    # 3 positions vs the real account
    try:
        totals = exchange.fetch_balance().get('total', {})
        for p in get_positions():
            sym = p['symbol']; coin = sym.split('/')[0]
            try: price = exchange.fetch_ticker(sym)['last']
            except Exception: issues[f"px:{sym}"] = f"no price for {sym}"; continue
            held = float(totals.get(coin, 0) or 0)
            if held * price < 1.0:
                if heal: remove_position(sym, "audit: not held"); healed.append(f"{coin}: tracked but not in the account, removed")
                else: issues[f"ghost:{sym}"] = f"{coin} tracked but not held"
                continue
            if p['quantity'] > 0 and abs(held - p['quantity']) / p['quantity'] > 0.05:
                if heal: update_position(sym, quantity=held); healed.append(f"{coin}: quantity corrected {p['quantity']:.6g} -> {held:.6g}")
                else: issues[f"qty:{sym}"] = f"{coin} quantity differs from account"
            if not p['tp1_done'] and p['stop_loss'] >= price: issues[f"sl:{sym}"] = f"{coin}: stop {p['stop_loss']:.6g} is at/above price (exit due)"
            if p['quantity'] * p['stop_loss'] >= 1.05 and stop_open(sym) is False and not (heal and ensure_stop(p)): issues[f"stop:{sym}"] = f"{coin}: no verified exchange stop"
            elif heal and stop_open(sym) and False: pass
    except Exception as e: issues["acct"] = f"account check failed: {str(e)[:80]}"
    # 4 coins in the account the bot does not track
    try:
        tracked = {p['symbol'] for p in get_positions()}
        orphans = [c for sym, c, a_, px in held_coins() if sym not in tracked]
        if orphans:
            if heal and ADOPT_UNTRACKED and not SELL_LEFTOVERS: adopt_untracked(); healed.append("untracked coins adopted with a stop: " + ", ".join(orphans))
            else: issues["orphans"] = "untracked coins (no stop): " + ", ".join(orphans)
    except Exception as e: issues["orphan_check"] = f"orphan check failed: {str(e)[:60]}"
    # 5 threads alive and responsive
    now = time.time()
    if now - STATE["hb_engine"] > 180: issues["engine"] = f"trading loop silent for {int(now-STATE['hb_engine'])}s"
    if now - STATE["hb_tg"] > 180: issues["telegram"] = f"Telegram listener silent for {int(now-STATE['hb_tg'])}s"
    # 6 configuration
    for k, v in (("TG_TOKEN", TG_TOKEN), ("TG_CHAT_ID", TG_CHAT_ID), ("BITGET_API_KEY", API_KEY), ("BITGET_API_PASSPHRASE", API_PASSPHRASE)):
        if not v: issues[f"cfg:{k}"] = f"{k} is not set"
    if not GROQ_KEY and not GEMINI_KEY: issues["ai"] = "no AI key set (rules-only mode, chat off)"
    # 7 breaker self-heal: resume after 15 quiet minutes
    global BOT_PAUSED
    if STATE["breaker"] and not [x for x in STATE["errors"] if now - x < 900] and heal:
        STATE["breaker"] = False; BOT_PAUSED = False; healed.append("circuit breaker released after 15 quiet minutes, buying resumed")
    if PENDING["action"] and now - PENDING["t"] > 120: PENDING.update(action=None)
    if trading_allowed() is False and not BOT_PAUSED: issues["limit"] = "daily loss limit reached: no new buys today"
    return issues, healed

def ai_diagnose(issues):
    voices = chat_voices()
    if not voices: return ""
    try: return voices[0][1]([{"role": "system", "content": "You are a maintenance engineer for a Bitget trading bot on Render. Give ONE short sentence: the most likely cause and the fix. No code."}, {"role": "user", "content": "; ".join(issues.values())[:900]}])[:300]
    except Exception: return ""

def run_audit(manual=False):
    STATE["last_audit"] = time.time()
    issues, healed = audit_system(heal=True)
    new = {k: v for k, v in issues.items() if k not in STATE["audit_open"]}
    gone = [k for k in STATE["audit_open"] if k not in issues]
    STATE["audit_open"] = issues
    if healed and not manual: send_alert("🩺 AUDIT HEALED:\n- " + "\n- ".join(healed))
    if new and not manual:
        diag = ai_diagnose(new) if not manual else ""
        send_alert("🩺 AUDIT PROBLEMS:\n- " + "\n- ".join(new.values()) + (f"\n🧠 {diag}" if diag else ""))
    if gone and not manual: send_alert("✅ Resolved: " + ", ".join(gone))
    if manual:
        send_alert("🩺 AUDIT\n" + ("✅ All checks passed." if not issues else "Open problems:\n- " + "\n- ".join(issues.values())) + ("\nHealed now:\n- " + "\n- ".join(healed) if healed else ""))

BUTTONS = {"💼 portfolio": "/portfolio", "🔎 markets": "/markets", "💬 chat": "/chat", "⚙️ system": "/system"}

def handle_command(txt):
    global BOT_PAUSED
    raw = txt.strip(); low = raw.lower(); low = BUTTONS.get(low, low); cmd, _, arg = low.partition(" ")
    if cmd == "/start": ensure_keyboard(True); show_portfolio()
    elif cmd in ("/portfolio", "/holdings", "/status"): show_portfolio()
    elif cmd == "/markets": show_markets(0)
    elif cmd == "/system": system_panel()
    elif cmd == "/stats": send_alert(stats_text())
    elif cmd == "/audit": run_audit(manual=True)
    elif cmd == "/gates": send_alert(gates_text())
    elif cmd == "/momentum": show(momentum_text(), momentum_kb())
    elif cmd == "/analyze":
        base = arg.strip().upper()
        if not base: send_alert("Usage: /analyze BTC  (or just type the coin name)")
        elif f"{base}/USDT" not in exchange.markets: send_alert(f"No {base}/USDT market.")
        else: send_alert(analyze_coin(f"{base}/USDT"))
    elif cmd == "/balance":
        try: send_alert(f"💰 Free USDT: ${exchange.fetch_balance()['free'].get('USDT', 0):.2f}")
        except Exception as e: send_alert(f"❌ Bitget API error: {str(e)[:150]}")
    elif cmd == "/pause": BOT_PAUSED = True; send_alert("⏸ Paused (no new buys; stops still work).")
    elif cmd == "/resume": BOT_PAUSED = False; STATE["breaker"] = False; STATE["errors"] = []; send_alert("▶️ Resumed.")
    elif cmd == "/reserve": reserve_cmd(arg)
    elif cmd in ("/sellall", "/sellexisting", "/break"):
        PENDING.update(action=cmd, t=time.time()); send_alert("⚠️ Send /confirm within 2 minutes to continue.")
    elif cmd == "/confirm":
        if PENDING["action"] and time.time() - PENDING["t"] < 120:
            a = PENDING["action"]; PENDING.update(action=None)
            with LOCK:
                if a == "/sellall": sell_all_positions()
                elif a == "/break": do_break()
                else: sell_existing_coins()
        else: send_alert("Nothing to confirm.")
    elif not raw.startswith("/") and len(raw) >= 2:
        base = raw.strip().upper()
        if 2 <= len(base) <= 10 and base.isalnum() and base not in STABLES and f"{base}/USDT" in exchange.markets:
            send_alert(analyze_coin(f"{base}/USDT"))          # coin name typed → analysis card
        else:
            _L.ctx = "chat"; chat_room(raw)                    # anything else → three-AI chat (unchanged)
    else: send_alert("Unknown command. Use the buttons or /start.")

def show_alert_cleared(mid):
    if mid: tg_api("editMessageText", {"chat_id": TG_CHAT_ID, "message_id": int(mid), "text": "🔔 ALERTS\nCleared."})

def handle_callback(data, mid=None):
    """Navigation buttons edit the SAME display message (mid) instead of posting new ones."""
    if mid: kv_set("disp_mid", mid)
    if data.startswith("mk:") or data.startswith("mkr:"):
        try: n = int(data.split(":")[1])
        except Exception: n = 0
        show_markets(n, mid, force=data.startswith("mkr:"))
    elif data in ("pf:r", "sys:status"): show_portfolio(mid)
    elif data == "sys:panel": system_panel(mid)
    elif data == "sys:pause": handle_command("/pause")
    elif data == "sys:resume": handle_command("/resume")
    elif data == "sys:stats": handle_command("/stats")
    elif data == "sys:break": handle_command("/break")
    elif data == "sys:audit": handle_command("/audit")
    elif data == "sys:gates": handle_command("/gates")
    elif data == "chat:new": handle_command("/newchat")
    elif data.startswith("analyze:"):
        base = data.split(":", 1)[1].upper()
        if f"{base}/USDT" in exchange.markets:
            show(analyze_coin(f"{base}/USDT"), inline([[("🔙 Momentum", "moms"), ("💼 Portfolio", "pf:r")]]), None, mid)
    elif data == "moms":
        show(momentum_text(), momentum_kb(), None, mid)
    elif data == "al:clear": kv_set("alert_ring", "[]"); show_alert_cleared(mid)

def listen_telegram():
    last = None
    if not TG_TOKEN or not TG_CHAT_ID:
        log("Telegram listener disabled: TG_TOKEN or TG_CHAT_ID is missing.")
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
                log("TG getUpdates HTTP 409: another bot instance is polling this token, or a webhook is still active. Stop duplicate instances.")
                time.sleep(10); continue
            if not response.ok or not r.get("ok"):
                log(f"TG getUpdates FAILED HTTP {response.status_code}: {r.get('description', response.text[:250])}")
                time.sleep(5); continue
            for upd in r.get("result", []):
                last = upd["update_id"]
                cb = upd.get("callback_query")
                if cb:
                    chat_id = str((cb.get("message") or {}).get("chat", {}).get("id", ""))
                    if chat_id == TG_CHAT_ID:
                        tg_api("answerCallbackQuery", {"callback_query_id": cb["id"]})
                        _L.ctx = "out"
                        try:
                            handle_callback(cb.get("data", ""), (cb.get("message") or {}).get("message_id"))
                        except Exception as e:
                            log(f"TG callback {cb.get('data')} failed: {e}")
                            note_error("telegram callback", e)
                            send_alert(f"⚠️ Button action failed: {str(e)[:180]}", layer="out")
                        finally:
                            _L.ctx = None
                    continue
                m = upd.get("message") or {}
                if str(m.get("chat", {}).get("id", "")) != TG_CHAT_ID: continue
                if m.get("text"):
                    try:
                        _L.ctx = "out"
                        handle_command(m["text"])
                        if m["text"].strip().startswith("/") or m["text"].strip().lower() in BUTTONS:
                            tg_api("deleteMessage", {"chat_id": TG_CHAT_ID, "message_id": m.get("message_id")})
                    except Exception as e:
                        log(f"TG command '{m['text'][:80]}' failed: {e}")
                        note_error("telegram command", e)
                        send_alert(f"⚠️ Command failed: {str(e)[:180]}", layer="out")
                    finally:
                        _L.ctx = None
        except Exception as e:
            log(f"TG Listener ERR: {e}")
            time.sleep(5)

# ================== MOMENTUM SCREENER + COIN ANALYZER (ADVISE-ONLY) ==================
# Nothing below places an order, moves a stop, or touches positions/trades/daily tables.
# It only reads tickers + OHLCV and posts text.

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

def momentum_score(sym, t, o1h, o4h):
    """Deterministic 0-100. Pure read-only scoring."""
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
    if 0 < pct <= 25:
        s += 15 if pct >= 5 else 10
    elif 25 < pct <= 40: s += 5
    if vol_ratio >= 2.0: s += 15
    elif vol_ratio >= 1.3: s += 10
    elif vol_ratio >= 1.0: s += 5
    if obv_up: s += 10
    return min(100, s), {"rsi": rsi, "adx": adx, "trend": trend_ok, "trend_4h": trend_4h, "vol_ratio": vol_ratio, "obv_up": obv_up}

def fake_risk_score(sym, t, o1h):
    """Deterministic 0-100 (higher = faker). Any `hard` flag = auto-reject regardless of score."""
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
    if pct > 50:
        flags.append(f"24h +{pct:.0f}%"); risk += 25
    return min(100, risk), hard, flags

def analyze_coin(sym):
    """Full card for one coin. Read-only, no orders, no state mutation."""
    try: t = exchange.fetch_ticker(sym)
    except Exception as e: return f"❌ {sym}: {str(e)[:100]}"
    try:
        o1h = exchange.fetch_ohlcv(sym, '1h', limit=100)
        o4h = exchange.fetch_ohlcv(sym, '4h', limit=50)
    except Exception as e: return f"❌ OHLCV {sym}: {str(e)[:100]}"
    ms, comp = momentum_score(sym, t, o1h, o4h)
    fr, hard, flags = fake_risk_score(sym, t, o1h)
    if hard: v = "⛔ AVOID (hard flag)"
    elif ms >= MOMENTUM_MIN_SCORE and fr <= MOMENTUM_MAX_FAKE_RISK: v = "✅ BUY-ADVICE"
    elif ms >= MOMENTUM_MIN_SCORE: v = "⚠️ WATCH (risk)"
    elif ms >= 40: v = "⏸ WAIT (momentum weak)"
    else: v = "⛔ AVOID (no momentum)"
    atr = _atr(o1h, 14); price = t.get('last') or 0
    if atr and price > 0:
        stop, target = price - 2 * atr, price + 3 * atr
        levels = f"Stop {stop:.6g} ({(stop/price-1)*100:+.2f}%) | Target {target:.6g} ({(target/price-1)*100:+.2f}%)"
    else: levels = "Levels unavailable (no ATR)"
    pct = t.get('percentage') or 0; rsi = comp.get('rsi'); adx = comp.get('adx')
    lines = [f"🔍 {sym} — ANALYZE", "━━━━━━━━━━━━━━━━━",
             f"Verdict: {v}   (M {ms} / Risk {fr})",
             f"Price ${price:.6g} | 24h {pct:+.1f}%"]
    if rsi is not None: lines.append(f"RSI {rsi:.0f}" + (f" | ADX {adx:.0f}" if adx else ""))
    if comp.get('trend'): lines.append(f"Trend EMA20>EMA50 ✅ | 4h {'✅' if comp.get('trend_4h') else '—'}")
    lines.append(f"Volume {(comp.get('vol_ratio') or 1.0):.1f}× avg | OBV {'rising ✅' if comp.get('obv_up') else 'flat/falling'}")
    lines.append(levels)
    lines.append("Flags: " + (", ".join(flags) if flags else "none"))
    if v.startswith("✅") and GROQ_KEY:
        try:
            dec, reason = ask_ai(sym, pct, t.get('quoteVolume') or 0, rsi or 50)
            lines.append(f"🧠 AI: {'SKIP — ' + reason if dec == 'SKIP' else reason}"[:200])
        except Exception as e: log(f"analyze ai err: {e}")
    return "\n".join(lines)

def momentum_screener():
    """Cheap pass → OHLCV scoring → top N. Read-only."""
    try: tickers = exchange.fetch_tickers()
    except Exception as e: log(f"momentum tickers err: {e}"); return []
    cheap = []
    for sym, t in tickers.items():
        base = sym.split('/')[0]
        if not sym.endswith('/USDT') or ':' in sym: continue
        if base in STABLES or base in EXCLUDE_COINS: continue
        if re.search(r'\d+[LS]$', base): continue
        pct, vol = t.get('percentage'), t.get('quoteVolume') or 0
        if pct is None or pct < 3 or vol < MOMENTUM_MIN_VOLUME: continue
        cheap.append((sym, t))
    cheap.sort(key=lambda x: x[1].get('quoteVolume') or 0, reverse=True)
    out = []
    for sym, t in cheap[:MOMENTUM_MAX_CANDIDATES]:
        try:
            o1h = exchange.fetch_ohlcv(sym, '1h', limit=60)
            o4h = exchange.fetch_ohlcv(sym, '4h', limit=30)
            ms, comp = momentum_score(sym, t, o1h, o4h)
            if ms < 30: continue
            fr, hard, flags = fake_risk_score(sym, t, o1h)
            if hard: continue
            out.append({"sym": sym, "score": ms, "risk": fr, "pct": t.get('percentage') or 0, "flags": flags})
        except Exception as e: log(f"momentum score {sym}: {e}")
    out.sort(key=lambda x: x["score"], reverse=True)
    return out[:MOMENTUM_TOP_N]

def momentum_scan():
    """Background: internal 15-min gate. Posts only NEW stable BUY-ADVICE picks."""
    if time.time() - STATE.get("momentum_last_scan", 0) < MOMENTUM_SCAN_SECONDS: return
    STATE["momentum_last_scan"] = time.time()
    if not trading_allowed(): return
    try: top = momentum_screener()
    except Exception as e: log(f"momentum_scan err: {e}"); return
    STATE["momentum"] = top
    current = {r["sym"] for r in top if r["score"] >= MOMENTUM_MIN_SCORE and r["risk"] <= MOMENTUM_MAX_FAKE_RISK}
    streak_old = STATE.get("momentum_streak", {})
    streak_new = {sym: streak_old.get(sym, 0) + 1 for sym in current}
    STATE["momentum_streak"] = streak_new
    posted = STATE.get("momentum_posted", set())
    for r in top:
        sym = r["sym"]
        if sym in posted: continue
        if streak_new.get(sym, 0) >= MOMENTUM_STABLE_SCANS:
            posted.add(sym)
            reason = ", ".join(r["flags"]) if r["flags"] else "clean"
            send_alert(
                f"🚀 NEW STABLE PICK: {sym}\n"
                f"Momentum {r['score']}/100 | Fake-risk {r['risk']}/100\n"
                f"24h {r['pct']:+.1f}% | {reason}\n"
                f"Held BUY-ADVICE for {streak_new[sym]} scans (~{streak_new[sym]*MOMENTUM_SCAN_SECONDS//60} min)\n"
                f"Type the coin name for the full card.",
                layer="alert")
    missed_old = STATE.get("momentum_missed", {})
    missed_new = {}
    for sym in list(posted):
        if sym not in current:
            missed_new[sym] = missed_old.get(sym, 0) + 1
            if missed_new[sym] >= 2:
                posted.discard(sym)
                send_alert(f"⬇️ {sym} dropped off stable list.", layer="alert")
        else: missed_new[sym] = 0
    STATE["momentum_missed"] = missed_new; STATE["momentum_posted"] = posted

def momentum_text():
    rows = STATE.get("momentum") or []
    if not rows:
        return "🚀 MOMENTUM\nNo scan yet — the bot scans every 15 min. Try again shortly."
    lines = [f"🚀 MOMENTUM — top {len(rows)} (last scan {time.strftime('%H:%M', time.gmtime())} UTC)"]
    for i, r in enumerate(rows, 1):
        v = "✅ BUY-ADVICE" if r["score"] >= MOMENTUM_MIN_SCORE and r["risk"] <= MOMENTUM_MAX_FAKE_RISK else \
            "⚠️ WATCH" if r["score"] >= MOMENTUM_MIN_SCORE else \
            "⏸ WAIT" if r["score"] >= 40 else "⛔ AVOID"
        lines.append(f"{i}. {r['sym'].split('/')[0]:<8} M {r['score']:>3}  R {r['risk']:>3}  {r['pct']:+6.1f}%  {v}")
    lines.append("\nTap a coin to analyze:")
    return "\n".join(lines)

def momentum_kb():
    rows = STATE.get("momentum") or []
    buttons = [[(f"🔍 {r['sym'].split('/')[0]}", f"analyze:{r['sym'].split('/')[0]}")] for r in rows[:5]]
    buttons.append([("💼 Portfolio", "pf:r"), ("⚙️ System", "sys:panel")])
    return inline(buttons)

# ---------------- MAIN ENGINE ----------------
def run_bot():
    init_db(); exchange.load_markets()
    rc = kv_get("reserve")
    if rc: EXCLUDE_COINS.add(rc)
    if SELL_LEFTOVERS: sell_existing_coins()
    elif ADOPT_UNTRACKED: adopt_untracked()
    ensure_keyboard(); send_alert("🚀 Bot started."); last_scan = 0
    while True:
        STATE["hb_engine"] = time.time()
        try:
            with LOCK:
                manage_positions(); verify_stops(); periodic_reports()
                if time.time() - STATE["last_audit"] >= AUDIT_SECONDS: run_audit()
                if time.time() - last_scan >= SCAN_SECONDS: last_scan = time.time(); scan_and_buy()
                momentum_scan()   # internal 15-min gate; read-only; posts only new stable picks
        except Exception as e: log(f"Loop Error: {e}"); note_error("loop", e)
        time.sleep(LOOP_SECONDS)

@app.route('/')
def home(): return "Sniper Bot is running 24/7!"

def supervisor():
    """Restarts a dead thread; if the trading loop hangs for 10 minutes, exits so Render restarts the service."""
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
            send_alert("🩺 Trading loop hung for 10 minutes; restarting the service."); time.sleep(2); os._exit(1)

if __name__ == "__main__":
    log("=== STARTING APP ===")
    for k, v in (("TG_TOKEN", TG_TOKEN), ("TG_CHAT_ID", TG_CHAT_ID), ("GROQ_API_KEY", GROQ_KEY), ("BITGET_API_PASSPHRASE", API_PASSPHRASE)):
        if not v: log(f"WARNING: {k} is missing!")
    prepare_telegram_polling()
    threading.Thread(target=supervisor, daemon=True).start()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))