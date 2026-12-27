# Slow-market test

**Question:** in markets that run for days or weeks, are some prices regularly wrong?
**Answer:** yes, a little. People overpay for "Yes". One rule passed every check, but the profit is small and uncertain. It is worth following on paper. It is not an income.

Run on 27 December 2026 on the full public history. Rules and pass marks were written before each stage: see [PLAN.md](PLAN.md).

## The rule that passed

- Market with several possible answers (for example, "Which company will…?").
- Buy "No" on one answer when "No" costs 50–75¢.
- The market is at least 1 day old and has more than 30 days to go.
- One bet per market, held to the result.

## Results

| Stage | Result for this rule |
|---|---|
| Practice (markets created before May 2026), every bet equal | +6.2% ± 2.4 |
| Exam (May–October 2026), every bet equal | +11.6% ± 4.5 |
| **Exam, real money available, $100 orders** | **+7.4% ± 6.0 per dollar: pass** |
| Practice, real money available, $100 orders | +1.0% ± 3.9 per dollar: not proven |

All figures are after the highest fee. Bets were held for about 53 days on average in the exam.

Ten rules sat the exam and four passed. The other three failed the real-money check: their profit was mostly in very small trades. At $100 per order they made +3.1%, +4.7% and −5.1%, all within the margin of error.

## What a small account would have made

| Account | Bought May–October 2026 | Bought January 2025–April 2026 |
|---|---|---|
| $1,000, $20 orders | about $17 a month, worst fall 15% | about $14 a month, worst fall 12% |
| $5,000, $50 orders | about $188 a month, worst fall 10% | about $55 a month, worst fall 8% |
| $20,000, $100 orders | about $569 a month, worst fall 4% | **lost** about $95 a month, worst fall 14% |

These are simulations. The falls count finished bets only, so a real account would have swung more.

## Reasons for caution

- **Uneven.** Most of the money was made from July 2026 onwards. Several earlier quarters were flat or lost (`account.txt`).
- **Small.** Half of these markets had less than $44 of "No" for sale at the right price over three days in the exam.
- **Slow.** Money is locked up for weeks.
- **Linked bets.** Answers in the same event win or lose together.
- **It may fade** as others notice it.

## Checks that tried to break it

- End dates changed after the result: rare (about 4% of early "Yes" markets), so not the cause.
- Without the 10 best events: still +10.8% ± 3.6 with every bet equal.
- One market per event: still +13.5% ± 5.6.
- Buying "Yes" in the same kind of market: −12.9% ± 8.5, as expected if "Yes" is overpriced.

## Next: follow it on days that have not happened yet

`forward.py` applies the frozen rule to markets created since 24 December 2026. It reads the public dataset only. It uses no wallet, places no orders and does not contact Polymarket.

**It runs by itself.** Windows starts `weekly.py` every day at 18:45, or at the next chance if the PC was off. You need to be signed in and online. Read the result in [tracker/report.md](tracker/report.md); every dummy bet is in the CSV files beside it, and errors go to `tracker/log.txt`.

There are two groups, fixed before either was looked at:

- **Official:** markets created since 24 December 2026. Only these count for the verdict.
- **Warm-up:** markets created from 4 November to 23 December 2026, which no earlier test used. For information only.

First run, 27 December 2026: the official group is still empty. The warm-up group has 416 dummy bets. 64 have finished: $566 profit on $2,779 (+20.3% ± 24.0, so it could be luck). The 352 open ones ($11,046) are down about $419 at the last price seen.

To set it up again: make a Python 3.11 environment in `%LOCALAPPDATA%\polymarket-tracker\venv` with `numpy pandas pyarrow fsspec aiohttp requests scipy tzdata pytest`, then run `schedule.ps1`. To stop it: `Unregister-ScheduledTask -TaskName PolymarketPracticeTracker`.

The verdict comes only after 300 official bets have finished. Because the bets are slow, expect that to take several months. **Do not change the rule on the way.**

## Run the study again

Set up Python as in [the copy test](../copy-test/README.md), plus `scipy` and `pytest`. The two downloads take about 20 minutes each.

```bash
python -m pytest -q
python daily.py 3 0:1433:1 5400
python slow.py > results.txt
python breakit.py > breakit.txt
python size.py 3 0:1433:1 5400
python money.py > money.txt
python account.py > account.txt
python enddate.py > enddate.txt
```

## Tracker check

Run on past dates (`--start 2026-10-16 --until 2026-11-04`), `forward.py` found the same 60 bets at the same prices as the study, where the two overlap. On 27 December 2026 the public data ended on 23 December, so there are no new bets yet.
