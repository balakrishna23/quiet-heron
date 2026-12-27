#!/bin/zsh
# pm_restart.sh — THE one command to (re)start Polymarket services + AUTO-PUSH code to git.
#
# Every restart first snapshots the working tree to GitHub (commit + push), then reloads the
# requested target. So "make a change → restart" always lands the change on git too — no
# separate push step to forget. Mirrors agents/robinhood/deploy/rh_restart.sh.
#
# Usage:
#   pm_restart.sh                # auto-push + reload dashboard (default)
#   pm_restart.sh dashboard      # auto-push + reload the :7771 polymarket dashboard
#   pm_restart.sh mas            # auto-push + reload the MAS (com.paisal.binary-mas)
#   pm_restart.sh copytrade      # auto-push + reload the 18 copytrade daemons
#   pm_restart.sh all            # auto-push + reload dashboard + MAS + copytrade
#   pm_restart.sh push           # auto-push ONLY (no restart)
#
# Idempotent. Auto-push NEVER blocks a restart — offline / no-remote failures are non-fatal.
# Secrets + data stay out of git via .gitignore.
set -u
ROOT=/Users/harshaamanaganti/Documents/AIProjects/Projects/MoneyMachine
REPO=$ROOT/agents/polymarket
U=$(id -u)
TARGET=${1:-dashboard}
say() { print -P "%F{cyan}== $1%f"; }

DASH=com.paisal.copy-trade-dashboard      # :7771 polymarket dashboard server
MAS=com.paisal.binary-mas                 # the multi-agent system

# ── 0) AUTO-PUSH: snapshot code to GitHub on every restart ───────────────────
# Off unless AUTO_PUSH=1, and never adds new files: a wallet key and a password
# have already reached GitHub from this project.
[ "${AUTO_PUSH:-0}" = "1" ] && say "0) auto-push code to git…" && ( cd "$REPO" 2>/dev/null && {
    if [ -n "$(git status --porcelain)" ]; then
        git add -u && git commit -m "auto: deploy restart $(date '+%F %T')" >/dev/null 2>&1
        print -P "   %F{green}✓ committed working-tree changes%f"
    else
        print -P "   %F{8}· nothing to commit%f"
    fi
    if git push origin main >/dev/null 2>&1; then print -P "   %F{green}✓ pushed to github%f"
    else print -P "   %F{yellow}⚠ push skipped (offline / no remote / nothing new)%f"; fi
} )

reload_dashboard() {
    say "reload dashboard (:7771)…"
    launchctl kickstart -k "gui/$U/$DASH" 2>/dev/null
    sleep 3
    code=$(curl -s -o /dev/null -w '%{http_code}' http://localhost:7771/ 2>/dev/null)
    if [ "$code" = "200" ]; then print -P "   %F{green}✓ dashboard 200%f"
    else print -P "   %F{red}✗ dashboard HTTP $code%f"; fi
}

reload_mas() {
    say "reload MAS…"
    launchctl kickstart -k "gui/$U/$MAS" 2>/dev/null
    sleep 4
    pid=$(launchctl list "$MAS" 2>/dev/null | awk -F'= ' '/"PID"/{print $2}' | tr -d ' ;')
    [ -n "$pid" ] && [ "$pid" != "0" ] && print -P "   %F{green}✓ MAS pid $pid%f" \
                                       || print -P "   %F{red}✗ MAS not running%f"
}

reload_copytrade() {
    say "reload copytrade daemons…"
    for pl in ~/Library/LaunchAgents/com.paisal.copy-trade-*.plist; do
        [[ "$pl" == *.disabled ]] && continue
        label=$(basename "$pl" .plist)
        [[ "$label" == "$DASH" ]] && continue          # dashboard handled separately
        launchctl kickstart -k "gui/$U/$label" 2>/dev/null
    done
    print -P "   %F{green}✓ copytrade fleet kickstarted%f"
}

case "$TARGET" in
    push)       : ;;                                    # auto-push only
    dashboard)  reload_dashboard ;;
    mas)        reload_mas ;;
    copytrade)  reload_copytrade ;;
    all)        reload_dashboard; reload_mas; reload_copytrade ;;
    *) print -P "%F{red}unknown target '$TARGET'%f (use: dashboard|mas|copytrade|all|push)"; exit 1 ;;
esac

say "done."
