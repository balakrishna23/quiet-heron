# Price-lag test: plan

Written on 27 December 2026, before running the test.

**Question:** in "Up or Down" markets lasting 5 or 15 minutes, does Polymarket lag behind the real coin price by enough to make money after fees?

**The simulated bot**
- Coins: BTC, ETH, SOL, XRP, DOGE, BNB, ZEC. Real prices are Binance prices for each second.
- Every second it works out a fair chance of "Up" from three things: how far the coin has moved since the market opened, the time left, and how much the coin has been moving over the last 30 minutes.
- It buys an outcome when the fair chance is higher than Polymarket's last buying price plus the fee, by at least 2, 4 or 8 cents.
- It sends a limit order at the last buying price. It is filled only if somebody really bought at that price or lower, after a delay, within 10 seconds.
- First fill per market only. Hold to the result. Pay the current fee: rate 0.05 for BTC, 0.01 for the other coins.

**The delay.** Public trade times are when the blockchain recorded the trade, which is later than when it was agreed. Ignoring that would let the bot see the future. The recording lag is measured on practice data, and the bot's delay is set to that lag plus 2 seconds.

**Rules compared:** 2 market lengths × 2 coin groups (BTC, others) × 3 thresholds × 3 time windows (whole market, first half, second half) = 36. No trades in the last 15 seconds.

**Two stages**
1. Practice: September and October. Pick the 5 best rules by strength of evidence, each with at least 500 fills.
2. Exam: 1 November to 23 December. Only those 5 rules sit it, once.

**Pass mark.** All of these must hold in the exam:
1. Average profit per $1 is above zero by more than its 99% margin of error.
2. It is above zero in November and in December separately.
3. For the other-coins group, it is still above zero without the best coin.

**What this cannot show:** whether faster bots would take the offer first. A pass means "build a practice version", not "start trading".

## Added after measuring the lag, before any profit was calculated

Recording lag measured on practice data: 3 seconds (strongest link between coin moves and trade prices). The bot's delay is therefore 5 seconds. A 3-second delay, meaning a bot that reacts instantly, is also run on practice data for information only.
