# Wrong-price test: plan

Written on 27 December 2026, before running the test.

**Question:** are there kinds of market where prices are regularly wrong, so that buying one kind of outcome pays after fees?

**Data:** the 16.1 million real bets from the copy test. No wallet is chosen; every bet of a kind counts.

**A "kind" combines:**
- Market: the first word of its web address (for example `nfl`, `highest`, `cs2`), or its form (winner, total, spread, draw, coin up/down, temperature, other), or any market.
- Price: any, 5–20¢, 20–40¢, 40–60¢, 60–80¢ or 80–95¢.
- Side: first outcome (usually "Yes"), second outcome, or either.
- Time left: any, under 1 hour, 1–6 hours or 6–24 hours.

**Two ways to trade each kind**
- Taking: buy at the real next price 5 seconds after someone else's bet, and pay the fee.
- Waiting: the result of the people whose waiting offers were filled, no fee. This is hopeful, because a new bot may be behind them in the queue.

Every market counts once, however many people bet on it. Bets ending on the same day count as one group when working out the margin of error.

**Two stages**
1. Practice: bets in September and October. Keep kinds with at least 300 markets on at least 30 days. Pick the 10 strongest for taking and the 10 strongest for waiting. If two picks share more than half of their markets, keep only the stronger.
2. Exam: bets from 1 November to 23 December, once, for those 20 only.

**Pass mark.** Profit above zero by more than its 99.75% margin of error (20 kinds are tried), and above zero in November and December separately. A waiting kind that passes must then also pass the strict fill test from the waiting-offer test.

**Known weakness:** the average results of takers and waiters for November and December had already been seen, split into crypto and non-crypto. The finer kinds had not.

## Correction and final check (written before the final check was run)

**Mistake found:** the first version averaged all bets inside each market. With perfectly fair made-up prices, that shows a false profit of up to 28% (`fair_check.py`). The corrected version counts only the first bet of each kind in a market. The first version's three passes are therefore void.

**The corrected version was run on exam data already seen once**, so its three passes are leads, not results:
- A: taking, XRP up/down, second outcome ("Down"), 20–40¢, under 1 hour left.
- B: waiting, any market, 5–20¢.
- C: waiting, totals, second outcome ("Under"), under 1 hour left.

**Final check:** 72 November–December data blocks never used in this test or the copy test. Three tries, so a 99% margin.
- A passes if its profit is above zero by more than the margin, and positive in both months.
- B and C must do the same, **and** make a profit when a simulated bot must get the fills. For B the bot leaves buy offers at 5, 8, 10, 12, 15 and 20¢ on both outcomes from 24 hours before the end (or the first trades) until 2 minutes before the end. For C it uses the refreshing bot from the waiting-offer test, 1 hour before the end, on totals. "Strict" fills must be above zero by more than the margin to pass. If only "hopeful" fills are, the answer is undecided.
