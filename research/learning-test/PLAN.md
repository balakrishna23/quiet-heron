# Learning test: plan

Written on 27 December 2026, before running the test.

**Question:** if the bot marks its own dummy bets, learns from the mistakes and tries again every month, does it do better than our frozen rule?

**Markets:** the same family as the frozen rule: slow markets with one answer out of several, buying "No", at 10–90¢, market at least 1 day old, any time left. Public history up to 31 October 2026 (bets) and 23 December 2026 (answers).

**The replay.** For each month from January 2025 to October 2026:
1. Take only bets whose answer was known before the month began. An answer counts as known 3 days after the planned end date or the last trade, whichever is later. (Markets that finish early mostly finish because "Yes" happened, so using them at once would teach the bot the wrong lesson.)
2. Learn how far the market price is usually off.
3. Place dummy bets in that month, once per market, held to the result.
4. Mark them, and repeat.

**What it may learn from:** price, planned time left, market age, number of answers in the event, and topic words in the question. It starts from the market's own price and only learns corrections to it.

**Three learners, fixed now**
- A, simple: a logistic model with strong shrinkage. Bets when it expects more than 5% profit after the fee.
- B, trees: a small boosted-tree model. Same 5% bar.
- C, our rule plus learning: the frozen rule, but skipping bets where model A expects a loss.

**Compared with:** the frozen rule with no learning, in the same months. The frozen rule was chosen using data up to April 2026, so before May 2026 it has the benefit of hindsight and the learners do not. May–October 2026 is the fair comparison.

**Margin of error:** the larger of two groupings (same event, same end week). Three learners are tried, so 98.3% margins.

**Pass marks**
- *Makes money:* profit per bet above zero by more than its margin over all months, and above zero in both January 2025–April 2026 and May–October 2026.
- *Learning helps:* in May–October 2026, profit per bet above the frozen rule's by more than the margin of the difference.
- A learner that makes money then needs the real-money check at $100 orders, as in the slow-market test.

A learner replaces the frozen rule only if it passes on new bets too. Until then it runs beside it.
