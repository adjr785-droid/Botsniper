import streamlit as st
import sqlite3
import pandas as pd
import ccxt
import time

st.set_page_config(page_title="Sniper Bot Dashboard", layout="wide", page_icon="🤖")
st.title("🤖 Bot Dashboard - Risk Managed")

# Connect to Bitget for live prices
exchange = ccxt.bitget()

def load_data():
    try:
        # The new script uses a 'trades' table and a 'positions' table
        conn = sqlite3.connect("sniper.db")
        df = pd.read_sql_query("SELECT * FROM positions", conn)
        trades = pd.read_sql_query("SELECT * FROM trades", conn)
        conn.close()
        return df, trades
    except Exception as e:
        return pd.DataFrame(), pd.DataFrame()

df, trades = load_data()

st.subheader("📈 Open Positions")
if df.empty:
    st.info("No open trades right now. The bot is scanning the market.")
else:
    live_prices = {}
    for sym in df['symbol']:
        try:
            live_prices[sym] = exchange.fetch_ticker(sym)['last']
        except:
            live_prices[sym] = 0.0

    df['Current Price'] = df['symbol'].map(live_prices)
    df['PnL ($)'] = (df['Current Price'] - df['entry_price']) * df['quantity']
    df['PnL (%)'] = ((df['Current Price'] - df['entry_price']) / df['entry_price']) * 100

    display_df = df[['symbol', 'entry_price', 'Current Price', 'quantity', 'PnL ($)', 'PnL (%)', 'stop_loss']]
    st.dataframe(display_df, use_container_width=True, hide_index=True)

st.write("---")
st.subheader("📜 Trade History")
if trades.empty:
    st.info("No closed trades yet.")
else:
    st.dataframe(trades.sort_values('ts', ascending=False), use_container_width=True, hide_index=True)
