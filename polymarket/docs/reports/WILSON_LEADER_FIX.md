# Wilson Leader Injection Fix

**Date:** 2026-04-07 13:45 UTC  
**Issue:** Copy-trade agent had 0 qualifying wallets each scan cycle  
**Root Cause:** wallet_history.json entries don't meet MIN_RESOLVED_POLY=32 threshold; new Wilson leaders weren't being used  
**Fix:** Added direct injection of top 5 Wilson-ranked wallets into watchlist

## Change Made

Modified `agents/agent_copy_trade.py` to add "WILSON LEADER INJECT" pass:
- Loads `wilson_leader.json` (top 5 from 6h rolling scan)
- Injects wallets with their lifetime stats (92/92, 79/79, 32/32, 190/190, 24/24)
- Marks them as tier="wilson_leader" for identification
- They compete in Tier 2 ranking (positions 6+) with high Wilson scores (0.86-0.96)

## Results Expected

Next cycle should show:
- ✅ Top 5 available: LochNLoad (0.960), 0x5540d34e4f11 (0.912), asokaskookas (0.893), dotProduct66 (0.879), dilampasius (0.862)
- ✅ Qualifying > 0 instead of resetting to 0
- ✅ Trades executing from proven performers immediately

## Testing

Run next optimizer cycle (~14:06 UTC) to verify watchlist includes Wilson leaders.
