#!/bin/bash
cd "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine" || exit 1
/usr/bin/python3 -u scripts/discover/filter_leaderboard.py > /tmp/paisal_filter_out.txt 2>&1
echo "rc=$?" >> /tmp/paisal_filter_out.txt
