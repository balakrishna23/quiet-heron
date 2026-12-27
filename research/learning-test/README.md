# Learning test

**Question:** if the bot marks its own dummy bets, learns and tries again every month, does it beat our frozen rule?
**Answer:** not so far. Learning on top of our rule did about the same as the rule alone. No learner passed the real-money check.

Run on 27 December 2026. Rules and pass marks were written first: see [PLAN.md](PLAN.md). The bot replayed 22 months, each time learning only from answers known by then.

## Every bet equal (`results.txt`)

| | All months | May–October 2026 (fair comparison) |
|---|---|---|
| Frozen rule, no learning | +9.0% ± 3.0 | +11.4% ± 3.2 |
| A: simple learner | +0.9% ± 12.1 | +5.7% ± 19.0 |
| B: trees | +4.7% ± 4.6 | +9.2% ± 4.6 |
| C: our rule + learning | +9.6% ± 2.9 | +11.9% ± 3.3 |

B and C passed "makes money" here. None passed "learning helps": C beat the frozen rule by only 0.4% ± 1.2.

About 13% of these bets had no answer yet. Counting only markets whose end date had passed gives nearly the same picture (`ended_check.txt`, added after seeing the results).

## Real money available, $100 orders (`money_check.txt`)

| | All months | May–October 2026 |
|---|---|---|
| Frozen rule, no learning | +2.0% ± 4.5 | +5.8% ± 5.9 |
| B: trees | −6.2% ± 6.4 | −2.0% ± 9.5 |
| C: our rule + learning | +2.7% ± 4.0 | +4.9% ± 6.2 |

**No learner passes.** B is dropped. C runs beside the frozen rule on dummy bets only.

**This also weakens the case for the frozen rule.** In the slow-market test it made +7.4% ± 6.0. Here the set is slightly different (it also includes older markets bought from May on, and ends on 15 December), and the profit is just inside its margin of error. The edge may be real, but it is close to the line.

## The weekly learning step

`answers.py` keeps the answer book (`../slow-market-test/tracker/answer-book.csv`): every dummy bet, its price, the learner's estimate, the answer, right or wrong, and whether a result was later corrected. It runs every evening and learns again when new answers arrive. A model only judges bets placed after it was made.

## Ideas from X posts, checked the same day

Five posts were read through a mirror site, because X refused direct access. Four link to a trader's profile with the poster's own tag.

| Idea | What our history says |
|---|---|
| Buy at 99.8–99.9¢ and collect | −0.13% ± 0.08 per bet; every band from 95¢ up lost (`nearly_sure.txt`) |
| Buy "Yes" on release deadlines | −11% to −15% on average; only the bands from 50¢ up are clearly losing (`deadline_yes.txt`) |
| Buy short Bitcoin outcomes at 13–25¢ | Not tested exactly. The nearest kind (5–20¢) failed its exam: +9.4% ± 14.5 |
| Sports trader, "MIT student" copying timing wallets | No method given to test. Copying winning wallets failed in our copy test |

These were quick extra checks without a written plan, so treat any positive number in them as a lead at most.
