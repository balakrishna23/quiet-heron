#!/bin/bash
cd "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine" || exit 1
/usr/bin/python3 -u scripts/discover/discover_backtest.py > /tmp/paisal_discover_backtest.txt 2>&1
echo "rc=$?" >> /tmp/paisal_discover_backtest.txt
