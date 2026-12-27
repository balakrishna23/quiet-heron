#!/usr/bin/env python3
"""
Solana Token Data Fetcher
Pulls live 24h volume, liquidity, and volatility from Birdeye/DexScreener
Updates Solana_Token_Opportunities.xlsx with real data
"""

import requests
import json
from datetime import datetime
from openpyxl import load_workbook

def fetch_dexscreener_data(token_address):
    """Fetch token data from DexScreener (free, no auth)"""
    try:
        url = f"https://api.dexscreener.com/latest/dex/tokens/{token_address}"
        resp = requests.get(url, timeout=5)
        if resp.status_code == 200:
            data = resp.json()
            if 'pairs' in data and len(data['pairs']) > 0:
                pair = data['pairs'][0]  # Top pair by volume
                return {
                    'volume_24h': float(pair.get('volume24h', {}).get('usd', 0)) / 1_000_000,  # in $M
                    'liquidity': float(pair.get('liquidity', {}).get('usd', 0)) / 1_000_000,
                    'price_change_24h': float(pair.get('priceChange', {}).get('h24', 0)),
                }
        return None
    except Exception as e:
        print(f"  ⚠️ {token_address}: {e}")
        return None

def estimate_scores(vol_m, liquidity_m, price_volatility):
    """Estimate liquidity and volatility scores from fetched data"""
    # Liquidity score: higher liquidity = higher score (1-10)
    liquidity_score = min(10, max(1, (liquidity_m / 10) * 10))

    # Volatility score: 24h price change magnitude (1-10)
    # Clamp to -100% to +100% range, then scale to 1-10
    vol_pct = min(100, max(-100, abs(price_volatility)))
    volatility_score = min(10, max(1, (vol_pct / 20)))

    return round(liquidity_score, 1), round(volatility_score, 1)

def main():
    print("🔍 Fetching live Solana token data...")
    print("")

    # Load existing spreadsheet
    wb = load_workbook('/Users/harshaamanaganti/Documents/Claude/Projects/Money Machine/data/solana_token_opportunities.xlsx')
    sheet = wb.active

    # Token addresses (Solana mainnet)
    token_map = {
        "SOL": "So11111111111111111111111111111111111111112",
        "BONK": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
        "WIF": "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm",
        "JUP": "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
        "RAY": "4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R",
        "PYTH": "HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3",
        "MAGIC": "magic8kMjrT8KJfKrqJmzh7SkqmFSQ6gfNgGVDCBJPzHk",
        "MNDE": "MangST3AgUorrhRwwYracvkcrBq3cvMHvMndQqxv5ie",
        "ORCA": "orcaEKTdK7LKz57chYcUdGQpwFK8vQWGtyKHs5G5gSc",
        "SRM": "SRMuApVgqbCmmp3uVrwpm4saRCNpJ1QmDE9AQcxqMvv",
        "DRIFT": "DrEjh3H3YcFNfBsqxS33nL3BGGP8jCqpDarHWnbhnK3",
    }

    updated = 0
    for row in range(2, sheet.max_row + 1):
        symbol = sheet.cell(row=row, column=2).value

        if symbol in token_map:
            print(f"  {symbol}...", end=" ", flush=True)
            data = fetch_dexscreener_data(token_map[symbol])

            if data:
                vol_m = data['volume_24h']
                liquidity_m = data['liquidity']
                volatility = data['price_change_24h']

                liquidity_score, volatility_score = estimate_scores(vol_m, liquidity_m, volatility)

                sheet.cell(row=row, column=4).value = round(vol_m, 1)
                sheet.cell(row=row, column=5).value = liquidity_score
                sheet.cell(row=row, column=6).value = volatility_score

                print(f"Vol=${vol_m:.1f}M Liq={liquidity_score:.1f} Vol={volatility_score:.1f} ✅")
                updated += 1
            else:
                print("⚠️ Failed")

    print("")
    print(f"✅ Updated {updated} tokens. Saving...")
    wb.save('/Users/harshaamanaganti/Documents/Claude/Projects/Money Machine/data/solana_token_opportunities.xlsx')
    print(f"📊 Done: Solana_Token_Opportunities.xlsx (updated {datetime.now().strftime('%Y-%m-%d %H:%M:%S')})")

if __name__ == "__main__":
    main()
