#!/bin/bash
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"

# Source secrets (POLYMARKET_PRIVATE_KEY, POLYMARKET_FUNDER)
if [ -f "$HOME/.config/paisal/agents.env" ]; then
    set -a
    source "$HOME/.config/paisal/agents.env"
    set +a
fi

cd "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine"

# Ensure Ollama server running for local LLM judge (qwen2.5:7b)
if ! curl -sf http://localhost:11434/api/tags > /dev/null 2>&1; then
    echo "[launcher] starting ollama server..." >> logs/binary_keepalive.log
    nohup /opt/homebrew/bin/ollama serve > /tmp/ollama.log 2>&1 &
    sleep 3
fi
# Pre-load best models (judge=qwen2.5:14b, fast exit=qwen2.5:3b)
/opt/homebrew/bin/ollama pull qwen2.5:14b > /dev/null 2>&1 &
/opt/homebrew/bin/ollama pull qwen2.5:3b  > /dev/null 2>&1 &
# Warm both for fast first inference
for m in qwen2.5:14b qwen2.5:3b qwen2.5:7b; do
    /opt/homebrew/bin/curl -s http://localhost:11434/api/generate \
        -d "{\"model\":\"$m\",\"prompt\":\"ready\",\"stream\":false,\"keep_alive\":\"30m\"}" \
        > /dev/null 2>&1 &
done

# Keepalive: restart on crash, exit if bot quits cleanly 5+ times in 60s
FAIL_COUNT=0
LAST_FAIL=0
while true; do
    /opt/homebrew/bin/python3 -m agents.polymarket.polymarket_cli paper
    EXIT=$?
    NOW=$(date +%s)
    if [ $((NOW - LAST_FAIL)) -lt 60 ]; then
        FAIL_COUNT=$((FAIL_COUNT + 1))
    else
        FAIL_COUNT=1
    fi
    LAST_FAIL=$NOW
    echo "[keepalive] bot exited code=$EXIT count=$FAIL_COUNT at $(date)" >> logs/binary_keepalive.log
    if [ $FAIL_COUNT -ge 5 ]; then
        echo "[keepalive] too many crashes — giving up" >> logs/binary_keepalive.log
        exit 1
    fi
    sleep 10
done
