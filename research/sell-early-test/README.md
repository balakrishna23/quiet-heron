# When to sell

**Question:** would our main rule earn more for the time money is tied up if it sold early instead of holding to the result?
**Answer:** mostly no. Six of seven ways passed the exam with every bet counted equally, but only one, "sell at 85¢", passed when counted in real money. It is followed live as a side count.

Run on 28 December 2026. The rules were written first: see [PLAN.md](PLAN.md).

## Results, exam months

| Way of selling | Every bet equal, against holding, per 30 days | By real money, against holding, per 30 days | |
|---|---|---|---|
| After 7 days | +8.70 ± 2.27 | +1.89 ± 4.38 | Failed |
| After 14 days | +6.59 ± 1.79 | +2.84 ± 3.35 | Failed |
| After 30 days | +3.02 ± 1.40 | −0.19 ± 2.53 | Failed |
| After 60 days | +0.59 ± 0.59 | −0.62 ± 1.04 | Failed |
| **At 85¢** | +2.65 ± 1.12 | **+2.73 ± 1.84** | **Passed; side count** |
| At 90¢ | +1.16 ± 0.72 | +0.78 ± 1.09 | Failed |

Numbers are percent of the money bet. "At 95¢" failed the exam, and "cut losses" did worse than holding in practice. In the older practice months "at 85¢" made no difference in real money (0.00 ± 1.06), so it is a lead, not a fact.

## The more important finding: what our main rule really earns

With every bet counted equally, "No" seemed to jump 3–4¢ within a day of buying. Counted by the money really on sale, there was no jump (`first_days.txt`). Our live bets agree: about 0.1¢ after a day. So part of the rule's past profit came from odd cheap trades nobody could have copied.

| The main rule, held to the end, per real dollar | Profit |
|---|---|
| Practice months | +0.9% ± 3.1 |
| Exam months | +7.4% ± 4.7 |
| **Both together** | **+3.2% ± 3.3** |
| Fills of $50–100, like our live bets | +1.7% ± 3.5 |
| Fills under $50, in quiet markets | +8.3% ± 4.2 |

**What this means:** expect about 3% per bet, not 7–12%. If there is an edge, it is mostly in quiet markets where only a little can be bought. That fits [a study of 766 million trades](https://arxiv.org/html/2612.15568), which finds pricing errors mainly in thinly traded markets.

The split by size was looked at after the exam, so it is a lead. The live plan now contains it as a prediction, written before any live bet finished.

## Files

`sell.py` (test), `first_days.py` and `money_check.py` (the real-money look), `test_sell.py` (checks). They use the files of the slow-market test.
