# Waiting-offer test

**Question:** if a small bot places buy offers and waits, does it make money?
**Answer:** no. All ten rules that sat the exam failed.

Run on 27 December 2026 with public data. The rules and pass mark were written first: see [PLAN.md](PLAN.md). The plan was changed once, before the exam, and the change is explained there.

## Results

Two bots were tried: one leaves its offer up, the other refreshes it every 5 or 20 seconds. Each had 288 rules.

| Practice, September–October | Leaves it up | Refreshes |
|---|---|---|
| Rules with at least 1,000 fills | 128 | 197 |
| Reliably made money | 0 | 0 |
| Reliably lost money | 115 | 191 |

The best exam result was +0.2% ± 5.0, which is no better than luck. It fell below zero without its best market type. Counting fills in the most hopeful way did not change any verdict.

**Why it fails:** the bot's offer is mostly taken when the price is about to move against it. In fast coin markets that cost roughly 10% per bet, even with an offer refreshed every 5 seconds.

**What about the good waiters found in the copy test?** They exist, but these simple rules do not reproduce what they do.

## Limits

- Offers follow the last traded prices, because the public data does not include the full list of open offers. A live bot would see fresher prices.
- Rebates paid to waiting traders are left out.
- It uses the closing time listed for each market. Some listed times may have been changed later.

## Run it again

Use the same Python set-up as [the copy test](../copy-test/README.md), plus `pytest`. First run that test's `markets.py`, then copy its `markets.parquet` and `end.npy` here.

```bash
B=1180:1322:3,1323:1332:3,1335:1433:3,1322:1331:3,1334:1433:3
python -m pytest -q
python extract.py 3 $B 3600
python refresh.py 3 $B 3600
python analyse.py > results.txt
```
