# Streak retest: plan

Written on 27 December 2026, before any profit in the retest period was calculated.

## Why a retest

All six ideas failed the exam in [PLAN.md](PLAN.md). One of them, "bet against a streak", failed because its margin of error was too wide, but it was above zero in practice (+1.7%), in the exam (+2.1%) and in the other November–December blocks (+2.2%).

That is weak evidence. It is the best-looking of 100 versions, so part of it is luck. A retest on data that had no part in choosing it settles the question.

**Already seen before writing this:** the results (not the prices or profits) for all months. After two equal results, the next 5-minute result was the opposite one 50.7% to 53.1% of the time in every month. What is not known is whether Polymarket's prices already include this.

## The one rule

- 5-minute "Up or Down" markets, every coin except Bitcoin.
- The last two rounds of that coin had the same result.
- 45 to 120 seconds into the round, buy the opposite side.
- Buying works exactly as in PLAN.md: 4 seconds after the decision, at what the next real buyer paid within 3 seconds, at most 1¢ above the price seen, between 3¢ and 97¢, one purchase per market, today's fee (rate 0.01), held to the result.

## Data

1 April to 31 August 2026, all 573 data blocks. None was used to choose or test any fast-market idea.

## Pass mark

All of these must hold:
1. Profit per dollar above zero by more than its 95% margin. Bets ending in the same hour count as linked. One rule, so no extra allowance for many tries.
2. Above zero in at least 4 of the 5 months.
3. Above zero without the best coin.

A pass means "run it as a separate live dummy bot". A fail closes the idea.

Shown for information only, with no effect on the verdict: 15-minute markets, Bitcoin, and buying 10 seconds later.

## Check before the result counts

The new program must give the same purchases as the exam program on the November–December blocks.
