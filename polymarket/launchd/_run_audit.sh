#!/bin/bash
cd "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine" || exit 1
/usr/bin/python3 -u scripts/audit/audit_leaderboard.py > /tmp/paisal_audit_out.txt 2>&1
echo "rc=$?" >> /tmp/paisal_audit_out.txt
