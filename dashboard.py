import streamlit as st
import sqlite3
import pandas as pd
import ccxt
import time

# Setup Page
st.set_page_config(page_title="Sniper Bot Dashboard", layout="wide", page_icon="🤖")
st.title("🤖 AI Sniper Bot - 20% Daily")
st.markdown("This dashboard reads the live database from your trading bot.")

# Connect to Bitget for live prices
exchange = ccxt.bitget()

def load_data():
    try:
        # Connect to the SQLite database
        conn = sqlite3.connect("sniper.db")
        df = pd.read_sql_query("SELECT * FROM positions", conn)
        conn.close()
        return df
    except Exception as e:
        return pd.DataFrame()

# Load the data
df = load_data()

if df.empty:
    st.info("🛑 No open trades right now. The bot is scanning the market.")
else:
    # Fetch live prices to calculate PnL
    live_prices = {}
    for sym in df['symbol']:
        try:
            live_prices[sym] = exchange.fetch_ticker(sym)['last']
        except:
            live_prices[sym] = 0.0

    df['Current Price'] = df['symbol'].map(live_prices)
    df['PnL ($)'] = (df['Current Price'] - df['entry_price']) * df['quantity']
    df['PnL (%)'] = ((df['Current Price'] - df['entry_price']) / df['entry_price']) * 100

    # Reorder columns for display
    display_df = df[['symbol', 'entry_price', 'Current Price', 'quantity', 'PnL ($)', 'PnL (%)', 'stop_loss']]
    
    # Display total stats
    total_pnl = df['PnL ($)'].sum()
    col1, col2, col3 = st.columns(3)
    col1.metric("Open Trades", len(df))
    col2.metric("Total Unrealized PnL", f"${total_pnl:.2f}")
    col3.metric("Next AI Scan", "Every 60 seconds")

    st.subheader("📈 Open Positions")
    st.dataframe(display_df, use_container_width=True, hide_index=True)

st.write("---")
st.caption("Auto-refreshing in 15 seconds...")
time.sleep(15)
st.rerun()
