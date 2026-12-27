# Price-lag test

**Question:** in 5- and 15-minute "Up or Down" coin markets, can a bot profit when Polymarket lags the real coin price?
**Answer:** no. All five rules that sat the exam lost money.

Run on 27 December 2026 with public data. The rules and pass mark were written first: see [PLAN.md](PLAN.md).

## Results

| Exam rule, November–December | Profit per $1 after fees | Fills |
|---|---|---|
| 15-min BTC, 8¢ edge, second half | −10.7% ± 11.5 | 2,102 |
| 15-min other coins, 8¢ edge, first half | −6.1% ± 6.8 | 4,086 |
| 15-min other coins, 4¢ edge, first half | −5.2% ± 4.7 | 8,295 |
| 15-min BTC, 2¢ edge, second half | −12.6% ± 7.9 | 2,964 |
| 15-min BTC, 2¢ edge, first half | −7.1% ± 5.0 | 3,245 |

In practice, none of the 36 rules made a reliable profit and 35 reliably lost. A bot that reacts instantly also had no profitable rule.

**Why it fails:**
- Polymarket is fast. Trades follow a coin move after about 3 seconds on the blockchain, most of which is probably recording delay. By 6 seconds nothing is left to catch.
- When a simple formula and Polymarket disagree, Polymarket is usually right. Across the practice rules, the bot bought at prices that were too high for how often it won.

This matters for the project: its scalping bot is built on the same idea.

## Limits

- Real prices come from Binance. The markets settle on a different price feed, so the formula is slightly off when the price is close to its starting level.
- The bot sees only trades, not the full list of open offers. A very fast professional set-up is not ruled out.

## Run it again

Use the same Python set-up as [the copy test](../copy-test/README.md), plus `scipy` and `pytest`, and copy that test's `markets.parquet` here.

```bash
B=1180:1322:3,1323:1332:3,1335:1433:3,1322:1331:3,1334:1433:3
python -m pytest -q
python coins.py BTC,ETH,SOL,XRP,DOGE,BNB,ZEC
python tape.py 3 $B
python analyse.py lag
python analyse.py exam 5
```
