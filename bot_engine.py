import os
import requests
from supabase import create_client

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

def get_live_prices():
    try:
        res = requests.get("https://api.india.delta.exchange/v2/tickers", timeout=10).json()
        prices = {}
        for item in res.get("result", []):
            if item["symbol"] in ["BTCUSD", "ETHUSD"]:
                prices[item["symbol"]] = float(item["close"])
        return prices
    except Exception as e:
        print("Price fetch error:", e)
        return {}

def run_bots():
    prices = get_live_prices()
    if not prices:
        return

    bots = supabase.table("bots").select("*").execute().data

    for bot in bots:
        pair = bot["pair"]
        current_price = prices.get(pair)
        if not current_price:
            continue

        balance = float(bot["balance"])
        profit = float(bot["profit"])
        in_trade = bot["in_trade"]
        entry_price = float(bot["entry_price"])

        if not in_trade and balance >= 100:
            supabase.table("bots").update({
                "in_trade": True,
                "entry_price": current_price,
                "status": "IN TRADE - LONG"
            }).eq("id", bot["id"]).execute()

        elif in_trade and entry_price > 0:
            change_pct = ((current_price - entry_price) / entry_price) * 100
            if change_pct >= 1.5 or change_pct <= -0.8:
                pnl = round((balance * change_pct) / 100, 2)
                new_balance = round(balance + pnl, 2)
                new_profit = round(profit + pnl, 2)

                supabase.table("trades").insert({
                    "bot_name": bot["name"],
                    "pair": pair,
                    "entry_price": entry_price,
                    "exit_price": current_price,
                    "pnl": pnl
                }).execute()

                if new_profit >= 500:
                    new_balance -= 500
                    new_profit -= 500
                    child_name = f"{bot['name']} Gen-{bot['id']+1}"
                    supabase.table("bots").insert({
                        "name": child_name,
                        "pair": pair,
                        "initial_capital": 500,
                        "balance": 500
                    }).execute()

                supabase.table("bots").update({
                    "balance": new_balance,
                    "profit": new_profit,
                    "in_trade": False,
                    "entry_price": 0,
                    "status": "SCANNING"
                }).eq("id", bot["id"]).execute()

if __name__ == "__main__":
    run_bots()
