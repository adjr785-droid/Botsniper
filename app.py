import os, time, sqlite3, requests, ccxt, threading
from flask import Flask

# --- CONFIGURATION ---
API_KEY = os.getenv("BITGET_API_KEY")
API_SECRET = os.getenv("BITGET_API_SECRET")
API_PASSPHRASE = os.getenv("BITGET_API_PASSPHRASE")
TG_TOKEN = os.getenv("TG_TOKEN")
TG_CHAT_ID = os.getenv("TG_CHAT_ID")
GROQ_KEY = os.getenv("GROQ_API_KEY")

# --- AGGRESSIVE 20% DAILY SETTINGS ---
TRADE_SIZE_USDT = 5.0        # $5 per trade (never less than MIN_TRADE_USDT)
MIN_TRADE_USDT = 5.0
SELL_LEFTOVERS = os.getenv("SELL_LEFTOVERS", "1") == "1"   # 1 = sell coins you already hold when the bot starts; set to 0 on Render after the first run
MAX_OPEN_POSITIONS = 3       # Max 3 coins at once
STOP_LOSS_PCT = 3.0          # Tight 3% stop loss
TRAILING_STOP_PCT = 2.0      # 2% trailing stop
TARGET_PROFIT_PCT = 20.0     # 20% Take Profit target

exchange = ccxt.bitget({
    'apiKey': API_KEY, 
    'secret': API_SECRET, 
    'password': API_PASSPHRASE, 
    'enableRateLimit': True,
    'options': {'createMarketBuyOrderRequiresPrice': False}   # Bitget: a market buy takes the USDT amount
})

app = Flask(__name__)
BOT_PAUSED = False

def send_alert(msg):
    if not TG_TOKEN or not TG_CHAT_ID: return
    try:
        requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", 
                      json={"chat_id": TG_CHAT_ID, "text": msg}, timeout=5)
    except Exception as e: print(f"TG SEND ERR: {e}", flush=True)

def ask_ai(symbol, change, volume, rsi):
    if not GROQ_KEY: return "BUY", "No AI key"
    prompt = f"Coin: {symbol}. 24h Change: {change:.1f}%. Volume: ${volume/1e6:.1f}M. 1h RSI: {rsi:.1f}. Is this a valid breakout or a dangerous pump-and-dump? Reply EXACTLY as:\nDECISION: [BUY or SKIP]\nREASON: [1 short sentence]"
    try:
        r = requests.post("https://api.groq.com/openai/v1/chat/completions",
            headers={"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"},
            json={"model": "llama-3.3-70b-versatile", "messages": [{"role": "user", "content": prompt}], "temperature": 0.2},
            timeout=10)
        text = r.json()['choices'][0]['message']['content']
        decision = "BUY" if "BUY" in text.upper() else "SKIP"
        reason = text.split("REASON:")[-1].strip() if "REASON:" in text else "No reason"
        return decision, reason
    except Exception as e: 
        print(f"AI ERR: {e}", flush=True)
        return "SKIP", "AI unavailable"

def init_db():
    conn = sqlite3.connect("sniper.db")
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS positions (symbol TEXT PRIMARY KEY, entry_price REAL, quantity REAL, stop_loss REAL, peak_price REAL, opened_at INTEGER)''')
    conn.commit(); conn.close()

def get_positions():
    conn = sqlite3.connect("sniper.db"); c = conn.cursor()
    c.execute("SELECT * FROM positions"); rows = c.fetchall(); conn.close()
    return rows

def add_position(symbol, entry, qty, sl):
    conn = sqlite3.connect("sniper.db"); c = conn.cursor()
    c.execute("INSERT OR REPLACE INTO positions VALUES (?, ?, ?, ?, ?, ?)", (symbol, entry, qty, sl, entry, int(time.time())))
    conn.commit(); conn.close()

def remove_position(symbol, reason):
    conn = sqlite3.connect("sniper.db"); c = conn.cursor()
    c.execute("DELETE FROM positions WHERE symbol=?", (symbol,))
    conn.commit(); conn.close()

def calculate_rsi(symbol):
    try:
        ohlcv = exchange.fetch_ohlcv(symbol, '1h', limit=20)
        closes = [x[4] for x in ohlcv]
        gains = [max(0, closes[i] - closes[i-1]) for i in range(1, len(closes))]
        losses = [max(0, closes[i-1] - closes[i]) for i in range(1, len(closes))]
        avg_gain = sum(gains) / 14
        avg_loss = sum(losses) / 14
        if avg_loss == 0: return 100
        return 100 - (100 / (1 + (avg_gain / avg_loss)))
    except: return 50

# --- SELL THE COINS YOU ALREADY HOLD ---
def sell_existing_coins():
    print("🔄 Selling coins already in the account...", flush=True)
    try:
        exchange.load_markets()
        totals = exchange.fetch_balance().get('total', {})
        sold, failed = [], []
        for coin, amount in totals.items():
            if not amount or amount <= 0 or coin in ['USDT', 'USDC', 'DAI']: continue
            symbol = f"{coin}/USDT"
            if symbol not in exchange.markets: continue
            try:
                price = exchange.fetch_ticker(symbol)['last']
                if amount * price < 1.0: continue          # dust
                for trig in (False, True):                 # free the coin from any open or stop orders
                    try:
                        for o in exchange.fetch_open_orders(symbol, params={'trigger': True} if trig else {}):
                            exchange.cancel_order(o['id'], symbol, {'trigger': True} if trig else {})
                    except Exception: pass
                time.sleep(1)
                free = exchange.fetch_balance()['free'].get(coin, 0)
                qty = float(exchange.amount_to_precision(symbol, free))
                if qty <= 0: failed.append(coin); continue
                exchange.create_market_sell_order(symbol, qty)
                remove_position(symbol, "Sold existing")
                sold.append(f"{coin} (~${qty*price:.2f})")
            except Exception as e:
                failed.append(coin); print(f"Sell existing error {coin}: {e}", flush=True)
        if sold: send_alert("🔴 SOLD EXISTING COINS:\n" + ", ".join(sold))
        if failed: send_alert("⚠️ Could not sell: " + ", ".join(failed))
        if not sold and not failed: send_alert("No existing coins to sell.")
    except Exception as e:
        print(f"Sell-existing Error: {e}", flush=True)
        send_alert(f"⚠️ Sell-existing error:\n{str(e)[:100]}")

# --- TELEGRAM COMMANDS ---
def listen_telegram():
    global BOT_PAUSED
    offset = 0
    while True:
        try:
            url = f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates?offset={offset+1}&timeout=30"
            r = requests.get(url, timeout=35).json()
            if not r.get("ok"): time.sleep(5); continue
            for upd in r["result"]:
                offset = upd["update_id"]
                if "message" in upd and "text" in upd["message"]:
                    txt = upd["message"]["text"].lower()
                    if txt == "/start": send_alert("🤖 Sniper Bot Active.\n/status\n/balance\n/pause\n/resume\n/sellexisting")
                    elif txt == "/status":
                        pos = get_positions()
                        if not pos: send_alert("🛑 No open trades.")
                        else:
                            msg = "📈 *OPEN TRADES*\n"
                            for p in pos:
                                sym, entry, qty = p[0], p[1], p[2]
                                try:
                                    price = exchange.fetch_ticker(sym)['last']
                                    msg += f"🪙 *{sym}*\nEntry: {entry} | Now: {price}\nPnL: ${(price-entry)*qty:.2f}\n\n"
                                except:
                                    msg += f"🪙 *{sym}*\nEntry: {entry} | (Price fetch error)\n\n"
                            send_alert(msg)
                    elif txt == "/balance":
                        try:
                            bal = exchange.fetch_balance()['free'].get('USDT', 0)
                            send_alert(f"💰 *Free USDT:* ${bal:.2f}")
                        except Exception as e:
                            send_alert(f"❌ *Bitget API Error:*\n`{str(e)[:150]}`\n\nPlease check your API keys on Render.")
                    elif txt == "/sellexisting": sell_existing_coins()
                    elif txt == "/pause": BOT_PAUSED = True; send_alert("⏸ Paused.")
                    elif txt == "/resume": BOT_PAUSED = False; send_alert("▶️ Resumed.")
        except Exception as e:
            print(f"TG Listener ERR: {e}", flush=True)
            time.sleep(5)

# --- 20% DAILY ENGINE ---
def run_bot():
    global BOT_PAUSED
    init_db()
    if SELL_LEFTOVERS: sell_existing_coins()   # sell coins already held (set SELL_LEFTOVERS=0 after the first run)
    print("🚀 20% Aggressive Bot Started.", flush=True)
    while True:
        try:
            # 1. Manage Open Positions
            for pos in get_positions():
                sym, entry, qty, sl, peak = pos[0], pos[1], pos[2], pos[3], pos[4]
                try:
                    price = exchange.fetch_ticker(sym)['last']
                    if price > peak: peak = price
                    trail = peak * (1 - TRAILING_STOP_PCT / 100)
                    
                    if price <= trail or price <= sl:
                        exchange.create_market_sell_order(sym, float(exchange.amount_to_precision(sym, min(qty, exchange.fetch_balance()['free'].get(sym.split('/')[0], qty)))))
                        remove_position(sym, "Stop/Trail")
                        send_alert(f"🔴 SOLD {sym} @ {price}\nPnL: ${(price-entry)*qty:.2f}")
                    elif price >= entry * (1 + TARGET_PROFIT_PCT / 100):
                        exchange.create_market_sell_order(sym, float(exchange.amount_to_precision(sym, min(qty, exchange.fetch_balance()['free'].get(sym.split('/')[0], qty)))))
                        remove_position(sym, "Take Profit")
                        send_alert(f"🟢 TAKE PROFIT (+20%) {sym} @ {price}\nPnL: ${(price-entry)*qty:.2f}")
                    else:
                        conn = sqlite3.connect("sniper.db"); c = conn.cursor()
                        c.execute("UPDATE positions SET peak_price=? WHERE symbol=?", (peak, sym))
                        conn.commit(); conn.close()
                except Exception as e:
                    print(f"Manage Error for {sym}: {e}", flush=True)

            # 2. Find New Trades
            if not BOT_PAUSED and len(get_positions()) < MAX_OPEN_POSITIONS:
                tickers = exchange.fetch_tickers()
                movers = []
                for sym, t in tickers.items():
                    if sym.endswith('/USDT') and 5.0 < (t.get('percentage') or 0) < 100.0 and (t.get('quoteVolume') or 0) > 5000000:
                        movers.append((sym, t['percentage'], t['quoteVolume'], t['last']))
                
                movers.sort(key=lambda x: x[1], reverse=True)
                
                for sym, chg, vol, price in movers[:3]:
                    if any(p[0] == sym for p in get_positions()): continue
                    rsi = calculate_rsi(sym)
                    if 50.0 <= rsi <= 70.0:
                        decision, reason = ask_ai(sym, chg, vol, rsi)
                        if decision == "BUY":
                            spend = max(TRADE_SIZE_USDT, MIN_TRADE_USDT)
                            qty = spend / price
                            try:
                                exchange.create_market_buy_order(sym, spend)
                                sl = price * (1 - STOP_LOSS_PCT / 100)
                                add_position(sym, price, qty, sl)
                                send_alert(f"🟢 *AI BUY:* {sym} @ {price}\nVol: {chg:.1f}% | RSI: {rsi:.1f}\n🧠 AI: {reason}")
                                break
                            except Exception as e: print(f"Buy error: {e}", flush=True)
        except Exception as e:
            print(f"Loop Error: {e}", flush=True)
        time.sleep(60) 

@app.route('/')
def home(): return "Sniper Bot is running 24/7!"

if __name__ == "__main__":
    print("=== STARTING APP ===", flush=True)
    if not TG_TOKEN: print("WARNING: TG_TOKEN is missing!", flush=True)
    if not TG_CHAT_ID: print("WARNING: TG_CHAT_ID is missing!", flush=True)
    if not GROQ_KEY: print("WARNING: GROQ_API_KEY is missing!", flush=True)
    if not API_PASSPHRASE: print("WARNING: BITGET_API_PASSPHRASE is missing!", flush=True)
    
    threading.Thread(target=run_bot, daemon=True).start()
    threading.Thread(target=listen_telegram, daemon=True).start()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))