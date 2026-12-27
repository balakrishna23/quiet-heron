#!/usr/bin/env python3
import sys, re
sys.path.insert(0, '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents')
from dashboard_server import _humanize_reason, _build_feed_rows

print("=== _humanize_reason unit tests ===")
tests = [
    ("order 0xabc is invalid. Size (1.36) lower than the minimum: 5",
     "1.36 shares < 5-share resting min"),
    ("invalid amount for a marketable BUY order ($0.9928), min size: $1",
     "bet $0.9928 below $1 exchange min"),
    ("insufficient depth 1.2 shares (need 2.4 for 2× order)",
     "thin book: 1.2 shares, need 2.4"),
    ("spread 0.35 (max 0.30)",
     "spread 0.35 > max 0.30"),
    ("market expiring in 5s (min 8s grace)",
     "market expires in 5s"),
    ("price too low 0.320 (dead market)",
     "price too low (dead market)"),
    ("not enough balance",
     "insufficient balance"),
]
all_ok = True
for raw, expected in tests:
    got = _humanize_reason(raw)
    ok = got == expected
    all_ok = all_ok and ok
    print(f"  {'✅' if ok else '❌'}  {got!r:<48}  (expected {expected!r})")

print()
print("=== Live feed HTML (last 30 min, reason strings) ===")
html = _build_feed_rows(30).decode("utf-8", "replace")
# Extract all reason cells from HTML
reasons = re.findall(r'<td[^>]*class="[^"]*reason[^"]*"[^>]*>([^<]+)</td>', html)
if not reasons:
    # try data-reason attr
    reasons = re.findall(r'data-reason="([^"]+)"', html)
if not reasons:
    # fallback: just show unique reason text patterns
    reasons = re.findall(r'title="([^"]+)"', html)

# Count by reason
from collections import Counter
counts = Counter(reasons)
print(f"  Unique reason types ({len(counts)}):")
for reason, count in counts.most_common(20):
    print(f"    {count:>3}×  {reason}")

if not reasons:
    # Dump a slice of HTML to see structure
    print("  (no reasons found — HTML snippet):")
    print(html[:2000])
