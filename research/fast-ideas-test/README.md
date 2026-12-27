# Ten more fast-market ideas

**Result: none passed.** Run on 27 December 2026 on public blockchain data, with no wallet and no orders. The rules were written first: [PLAN.md](PLAN.md) and [PLAN-STREAK.md](PLAN-STREAK.md).

## The exam

Ten ideas in 100 versions were tried on 123,000 markets from September and October. Two versions looked reliably profitable, about what luck gives, and 52 reliably lost. Six ideas made a practice profit and sat the exam (1 November to 23 December, 99.5% margins).

| Idea | Practice | Exam | Verdict |
|---|---|---|---|
| Corrected formula, 15 min | +4.1% | −1.0% ± 7.6 | Failed |
| Proper ending, 15 min | +4.0% | −10.9% ± 19.1 | Failed |
| Bet against a streak, 5 min | +1.7% | +2.1% ± 5.4 | Failed, then retested |
| Follow a price jump, 15 min | +0.6% | +2.6% ± 8.2 | Failed |
| Nervous market, 5 min | +0.6% | −20.2% ± 16.7 | Failed |
| Cheap pair, 15 min | +0.1% | +0.0% ± 2.3 | Failed |
| Late favourite, Bitcoin leads, trade rush, learning bots | below zero | not taken | Failed in practice |

All six are for coins other than Bitcoin.

## The streak retest

Betting against a streak was above zero in every period, but too uncertain to pass. It got one retest on data no fast-market idea had used: April to August 2026.

| | Profit per dollar (95% margin) | Bets |
|---|---|---|
| **5-minute markets, other coins** | **−0.2% ± 1.1** | 80,775 |
| Months above zero | 2 of 5 | |
| Without the best coin | −0.5% ± 1.2 | 62,306 |

**Failed. The idea is closed.**

## What it means

- **The habit is real, but already in the price.** After two equal results, the opposite one follows slightly more than half the time, in all 13 months we have. In the retest the bet won 52.19% of the time and cost 52.02¢ on average. The fee takes what is left.
- **A better formula is not enough.** Matching the real settlement method raised the formula's agreement with results from about 90% to 98–99%. It still lost, so other traders know this too.
- **The best of many tries flatters itself.** The corrected formula fell from +4.1% to −1.0%, and the streak idea from about +2% to −0.2%.
- **Bitcoin is worst.** It has the sharpest prices and five times the fee rate. In the exam period most ideas lost more there.

## Limits

- The bot sees finished trades, not the full list of open offers.
- Coin prices come from Binance. The markets settle on a different feed.
- Zcash hardly trades in these markets, so it adds almost nothing.
- Today's fees are applied to all periods.

## Run it again

Use the Python set-up of [the copy test](../copy-test/README.md) plus `scipy`, `xgboost` and `pytest`. Copy that test's `markets.parquet` here. Coin prices come from [coins.py](../price-lag-test/coins.py) in the price-lag test. The full download is several gigabytes.

```bash
python tape.py 2 1180:1433
python -m pytest -q
python guard.py                  # practice and exam, stopped if the PC runs short of memory
python streak.py check
python streak.py get 607:1180
python streak.py result
```

Results: [practice](results-practice.csv), [exam](results-exam.txt), [streak retest](results-streak.txt).
