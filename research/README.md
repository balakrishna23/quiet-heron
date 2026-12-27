# Research: what we tested

All on public blockchain data, 27 December 2026. No wallet, no orders. The studies used no Polymarket service; the live dummy bets read its public price feed. Rules were written before the results for every test except the first.

| Idea | Result | Verdict |
|---|---|---|
| [Copy winning wallets](copy-test/README.md) | 48 versions, none reliably profitable | Failed |
| [Place offers and wait](waiting-offer-test/README.md) | 10 of 576 rules sat an exam, none passed | Failed |
| [Chase coin prices when Polymarket lags](price-lag-test/README.md) | All 5 exam rules lost money | Failed |
| [Find wrongly priced kinds of fast market](wrong-price-test/README.md) | 3 leads, none usable on fresh data | Failed |
| [Buy "No" in slow markets](slow-market-test/README.md) | 1 rule passed every check: +7.4% ± 6.0 per dollar in the exam, but only +1.0% ± 3.9 on older data | **Follow on paper** |
| [Let the bot learn from its own answers](learning-test/README.md) | About the same as our rule alone; no learner passed the real-money check | Failed so far; runs beside our rule |
| [Offer less and wait, in slow markets](patient-test/README.md) | All 8 versions lost in practice; the best made −3.2% ± 7.0 in the exam | Failed |
| [Ten more ideas for fast markets](fast-ideas-test/README.md) | 6 of 10 sat an exam, none passed. The best one was retested on 80,775 older bets: −0.2% ± 1.1 | Failed |

## What we learned

- Fast markets are priced by professionals. A simple bot there mostly pays them. Even real habits, such as streaks ending slightly more often than not, are already in the price.
- The best of many tries always looks better than it is. Only new data shows the truth.
- Slow markets are less sharp. People overpay for "Yes, it will happen".
- Cheap offers in slow markets get filled mostly when we are wrong, so patience does not pay.
- That edge is small, and only small amounts can be bought at good prices.
- A test can lie. One method showed up to 28% profit where none was possible (see the wrong-price test).

## Next step

Separately, [15-minute dummy bots](fast-test/README.md), including a fast one with live price streams, bet on coin moves for quick feedback; we expect them to lose. For the main rule, two jobs run by themselves: [live dummy bets](live-test/README.md) every 10 minutes, and marking plus learning every evening at 18:45 ([report](slow-market-test/tracker/report.md)). Wait for 300 finished bets.
