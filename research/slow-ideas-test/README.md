# More tactics for slow markets

**Question:** in slow markets, do other habits of the crowd leave wrong prices we can use?
**Answer:** almost none that survive real money. Of 54 versions, one passed everything, and only just. It now has its own dummy bot.

Run on 28 December 2026. Rules and pass marks were written first: [PLAN.md](PLAN.md) and [PLAN-FAVOURITE.md](PLAN-FAVOURITE.md).

## Results

| Tactic that sat the exam | Exam, every bet equal | Real money, $100 orders | |
|---|---|---|---|
| **"No" at 75–90¢ on a far-off deadline** | +7.2% ± 6.4 | **+6.9% ± 6.8** | **Passed, just** |
| "No" at 25–50¢ on a far-off deadline | +32.0% ± 27.4 | +1.9% ± 31.3 | Failed |
| "No" after it jumped 20¢+ | +19.6% ± 15.1 | +6.7% ± 13.9 | Failed |
| "No" on the runner-up | +3.2% ± 2.9 | −3.1% ± 3.5 | Failed |
| "No" after it fell 20¢+ (hype for "Yes") | +33.5% ± 43.1 | – | Failed |
| "No" after it fell 10¢+, up to 30 days left | +8.0% ± 8.5 | – | Failed |
| "No" when all the "Yes" prices add up to 110¢+ | +5.3% ± 3.3 | – | Failed: mostly our main rule again |
| "No" after it rose 10¢+, up to 30 days left | +0.4% ± 5.2 | – | Failed |
| Far-off favourites, 5 versions | −3% to +3% without our main rule's bets | – | Failed |

Full tables: `results.txt`, `results-favourite.txt`, `money.txt`.

## What we learned

- **"No" does the work, not the clever part.** Plain "No" on yes/no questions with more than a month left did almost as well as most of these tactics (`compare.txt`).
- **Do not chase.** Buying a "Yes" that had just jumped lost 8–24% in practice, in all eight versions.
- **Tiny trades flatter.** Three of four exam winners fell apart when only the money really on sale counted.
- **An outside claim did not hold for us.** [A study](https://arxiv.org/html/2602.19520) finds far-off favourites too cheap, most of all in politics. Our rule already takes the part of that we could find.

## Be careful with the one that passed

It was the best of many tries, on months we had used before. So it gets a [dummy bot](../live-test/PLAN-DEADLINE.md) with its own count, nothing more.

**The fair estimate is about 3.6%, not 7%.** Over all months, counting only questions whose date has passed, it made **+3.6% ± 3.2** per real dollar (2,308 questions, `ended.txt`). Counting everything finished gives less (+1.6% in the older months), but that is unfair to "No": a "Yes" can finish early, while a "No" has to wait for the date.

## Files

`ideas.py` (practice and exam), `money.py` (real-money check), `compare.py` and `ended.py` (extra looks), `test_ideas.py` (checks). They use the files of the slow-market test.
