# Fast dummy bot: plan

Written on 27 December 2026, before its first bet. Dummy bets only: public prices, no login, no wallet, no order code.

**Question:** if prices are pushed to us live and we watch all the time, can the 15-minute formula win?
**What we expect:** a loss. In the price-lag test even a bot that reacted at once had no profitable rule.

**What is new:** Polymarket's and Binance's live price streams, and a check about 50 times a second from minute 3 to minute 14 of each round.
**What is the same as the Formula bot:** the eight coins, the formula, the 5¢ edge after fees, $20 a bet, at most 1¢ worse than the price seen, and Polymarket's fee. The first chance in each market is taken, and no other.

**Three speeds for every chance**
- *No delay:* buys at the price seen. Nobody can do this; it is the best case.
- *Fast bot, 0.25 seconds:* our real speed. A request to Polymarket from this PC takes 0.15 to 0.18 seconds, plus time to prepare an order.
- *Slow copy, 1 second.*

If the price has run away, that speed gets no bet. Comparing the rows shows what speed is worth, so there is no need to pay for a server to find out.

**No bet** if either stream has gone quiet, if our copy of the prices disagrees with Polymarket's own best price, or if the coin prices around the start of the round are missing.

**Verdict:** only for the 0.25 second row, on its first 1,000 finished bets. Pass: profit per dollar above zero by more than its 95% margin of error, with all coins in the same round counted as linked. The settings do not change on the way.
