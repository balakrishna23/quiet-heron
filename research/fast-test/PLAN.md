# 15-minute dummy bots: plan

Written on 27 December 2026, before the first bet. Dummy bets only: public prices, no login, no wallet, no order code.

**Question:** can a bot on this PC win at 15-minute "Up or Down" coin bets, and does learning help?
**What we expect:** a loss. All five 15-minute rules in the price-lag exam lost money. The point is fast, honest feedback.

**Markets:** Bitcoin, Ethereum, Solana, XRP, Dogecoin, BNB, Zcash and Hyperliquid. The result compares the coin's average price over the last 60 seconds with the 60 seconds before the start.

**When it looks:** 3, 7, 11 and 13½ minutes after the start. If it is more than 20 seconds late (PC asleep), it skips that look.

**Three bots, at most one $20 bet each per market**
- *Formula:* works out the fair chance from the live coin price, how jumpy the coin has been and the time left. Bets when that beats the price plus fee by 5¢ a share.
- *Learner:* starts from Polymarket's price and learns from every finished look when that price is off. Bets when it expects at least 2¢ a share after the fee. It waits for 300 finished looks. It learns again after every round and only from rounds already finished.
- *Coin toss:* bets on a random side at the first look. It shows what betting without skill costs.

**Real delay.** The bot decides, then reads the order book again, as a real order would arrive later. It pays the new price, only up to 1¢ above the price it decided on, and only what is on sale. If the price has run away, there is no bet. The market's own fee is charged.

**Verdict:** for Formula and Learner, after 1,000 finished bets each. Pass: profit per dollar above zero by more than its margin of error (97.5%, two bots; all coins in the same 15 minutes count as linked). Good stretches before that do not count. The settings above do not change on the way; a new idea becomes a new bot with its own count.
