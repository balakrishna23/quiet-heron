#!/bin/bash
cd "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine" || exit 1
/opt/homebrew/bin/python3 -u scripts/audit/audit_leaderboard.py > /tmp/paisal_audit_now.txt 2>&1
echo "rc=$?" >> /tmp/paisal_audit_now.txt
