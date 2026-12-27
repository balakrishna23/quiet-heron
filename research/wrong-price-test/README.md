# Wrong-price test

**Question:** are there kinds of market where prices are regularly wrong, so a simple bot can profit?
**Answer:** none that a simple bot could use. Three leads appeared, and none survived the final check.

Run on 27 December 2026. Rules, pass mark and the correction below are in [PLAN.md](PLAN.md).

## A mistake we caught

The first version seemed to find big profits, up to +22% in the exam. They were false. It averaged all bets inside each market, which favours markets that ran straight to a win. On made-up prices where nobody can have an edge, the same method "found" up to +28% (`fair_check.py`).

The corrected version counts only the first bet in each market. **If a backtest in this project ever looks this good, run this check first.**

## Results after the correction

About 1,000 kinds of market were tried for taking offers, and 14 looked reliably good in practice. Luck alone would give about 25, so there is no sign of an edge.

The three leads were then checked on 72 fresh data blocks:

| Lead | Fresh data | Verdict |
|---|---|---|
| Buy XRP "Down" at 20–40¢, under 1 hour left | +2.3% ± 5.0 | Within the margin of error |
| Waiting offers at 5–20¢, what real people earned | +6.8% ± 3.1 | Real, but see below |
| The same, for a simulated bot | −27% (strict), −19% (hopeful) | Clearly loses |
| Waiting offers on "Under", what real people earned | +3.0% ± 3.8 | Within the margin of error |

**Why real people earn 6.8% and the bot loses:** a bot that leaves offers at fixed low prices gets filled when the price is crashing through them. The likely explanation is that the successful traders move their offers down before that happens.

## Run it again

Set up Python as in [the copy test](../copy-test/README.md), plus `scipy` and `pytest`. You need that test's data here first, and the `refresh` data from [the waiting-offer test](../waiting-offer-test/README.md).

```bash
python fair_check.py
python bias.py > results.txt
B=1323:1332:3,1335:1433:3,1322:1331:3,1334:1433:3
(cd deep && cp ../../copy-test/end.npy . && python -m pytest -q && python deep.py 3 1180:1322:3,$B)
KS=$(python -c "print(','.join(str(k) for a in '$B'.split(',') for k in range(*map(int,a.split(':')))))")
(cd fresh && mkdir -p copies && python extract.py 2 "$KS" 3600)
python final.py
```
