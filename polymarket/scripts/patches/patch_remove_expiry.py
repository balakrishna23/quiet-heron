path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/agent_copy_trade.py'
with open(path, 'r') as f:
    src = f.read()

# Replace the entire expiry check block with a pass-through
old = '''    # ── Market expiry check — skip if too little time remains ────────────────
    # Crucial for BabaJohn-style 5-min markets: if the market closes in <2 min
    # there's not enough time to fill and benefit from the trade.
    if condition_id:
        try:
            mr = _SESSION.get(f"{POLY_HOST}/markets/{condition_id}", timeout=8)
            if mr.ok:
                mkt = mr.json()
                end_iso = mkt.get("end_date_iso", "")
                if end_iso:
                    from datetime import timezone as _tz
                    end_dt  = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
                    secs_left = (end_dt - datetime.now(_tz.utc)).total_seconds()
                    if secs_left < MIN_MARKET_SECS_LEFT:
                        return False, (f"market expires in {secs_left:.0f}s "
                                       f"(need >{MIN_MARKET_SECS_LEFT}s)")
                if not mkt.get("accepting_orders", True):
                    return False, "market not accepting orders (closed)"
        except Exception:
            pass  # if CLOB is slow, don't block the trade — let orderbook check decide'''

new = '''    # ── Market expiry check — DISABLED ──────────────────────────────────────
    # Removed: API returns stale end_date_iso for HF markets, causing false
    # negatives. Freshness is enforced by MAX_TRADE_AGE_S (30s) at poll time.
    # Only check: is the market still accepting orders?
    if condition_id:
        try:
            mr = _SESSION.get(f"{POLY_HOST}/markets/{condition_id}", timeout=8)
            if mr.ok:
                mkt = mr.json()
                if not mkt.get("accepting_orders", True):
                    return False, "market not accepting orders (closed)"
        except Exception:
            pass  # if CLOB is slow, don't block the trade — let orderbook check decide'''

if old in src:
    src = src.replace(old, new, 1)
    with open(path, 'w') as f:
        f.write(src)
    print("✅ Expiry check removed. Only 'accepting_orders' check remains.")
else:
    print("⚠ Target not found.")
