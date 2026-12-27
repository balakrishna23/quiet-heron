# Paisal Agent Safeguards

**Last Updated:** 2026-04-07 09:58 UTC  
**Purpose:** Prevent silent failures like the TCC/launchd permission issue that stopped trading for hours

## Issues This Addresses

### 1. **TCC (Transparency, Consent, Control) Silent Failure**
- **Problem:** LaunchAgent couldn't access ~/Documents due to macOS security restrictions
- **Symptom:** Agent appeared running but couldn't load POLYMARKET_PRIVATE_KEY from env file
- **Result:** Agent ran silently for hours without executing any trades

### 2. **Stale wallet_history Breaking Copy Logic**
- **Problem:** Old persistent wallets didn't meet MIN_RESOLVED_POLY=32 threshold
- **Result:** Qualifying wallets reset to 0 every scan cycle
- **Fix:** Wilson Leader Injection — use top 5 ranked wallets directly each cycle

## Safeguards Implemented

### A. Launch Script Error Detection
**File:** `~/.config/paisal/launch_all_agents.sh`
- Added `set -e` to exit on first error
- Validates POLYMARKET_PRIVATE_KEY after sourcing agents.env
- **Fails loudly** if env vars aren't set (not silently)
- Logs startup events to `~/.config/paisal/logs/startup.log`

### B. LaunchAgent Configuration
**File:** `~/Library/LaunchAgents/com.paisal.agents.plist`
- WorkingDirectory: ~/.config/paisal (outside ~/Documents)
- Log output: ~/.config/paisal/logs/ (accessible to launchd)
- Removed invalid EnvironmentVariablesFile key

**Why:** Avoids TCC restrictions by keeping launch point outside ~/Documents

### C. Hourly Health Check Monitoring
**File:** `~/.config/paisal/health_check.sh`
**LaunchAgent:** `~/Library/LaunchAgents/com.paisal.health-check.plist`
**Frequency:** Every 3600 seconds (1 hour)

**Checks:**
1. Process running (ps aux check)
2. Private key loaded (scans logs for "is not set" errors)
3. Trade activity (checks for cycles in last 2 hours)
4. Permission issues (scans for "Operation not permitted" errors)

**Result:**
- Logs to `~/.config/paisal/logs/health_check.log`
- Creates draft alert email to OWNER_EMAIL if any check fails
- Includes remediation steps in alert

### D. Wilson Leader Dynamic Injection
**File:** `agents/agent_copy_trade.py` (lines ~2650)

Bypasses stale wallet_history by:
- Loading top 5 from `agents/wilson_leader.json` each cycle
- Injecting them with lifetime stats (92/92, 79/79, 32/32, 190/190, 24/24)
- They rank in Tier 2 with high Wilson scores (0.86-0.96)
- Result: Qualifying wallets > 0, trades execute immediately

## Testing

### Test Health Check
```bash
~/.config/paisal/health_check.sh
# Expected: All 4 checks pass ✅
```

### Check Logs
```bash
ls -la ~/.config/paisal/logs/
tail -20 ~/.config/paisal/logs/health_check.log
```

### Verify LaunchAgents
```bash
launchctl list | grep paisal
# Should show: com.paisal.agents and com.paisal.health-check
```

## Recovery If Agent Stops

1. Run health check: `~/.config/paisal/health_check.sh`
2. Check logs: `tail -50 ~/.config/paisal/logs/copytrade.log`
3. Restart: `launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.paisal.agents.plist && sleep 2 && launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.paisal.agents.plist`
4. Verify: `ps aux | grep agent_copy_trade.py`

## Key Principles

✅ **Fail Loudly** — Not silently (exit with error, log clearly)  
✅ **Monitor Hourly** — Health check catches issues within 60 minutes  
✅ **Dynamic Wallets** — Wilson leaders updated every 6h, injected every cycle  
✅ **Logs Outside ~/Documents** — Avoids TCC restrictions entirely  
✅ **Alert on Failure** — Email draft when any critical system fails

---
**Created:** 2026-04-07  
**Last tested:** 2026-04-07 09:58 UTC (all checks passing)
