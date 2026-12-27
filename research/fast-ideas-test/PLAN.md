# Fast ideas test: plan

Written on 27 December 2026, before any profit was calculated.

**Question:** does any of ten new ideas make money in the 5- and 15-minute "Up or Down" coin markets, after fees?

**What we expect:** most or all will fail. Four earlier tests of fast markets found nothing.

## The ten ideas

Every idea is tried on 5- and 15-minute markets, and separately for Bitcoin (fee rate 0.05) and the six other coins (0.01), unless it says otherwise.

| Idea | When it buys | Versions |
|---|---|---|
| 1. Proper ending | The result uses average prices, so near the end part of it is already fixed. In the last 90 seconds, buy when that exact sum beats the price plus fee by 3¢ or 6¢ | 8 |
| 2. Late favourite | Buy the side priced 80–90¢ or 90–97¢, with 60–120 or 20–60 seconds left | 16 |
| 3. Price jump | A side's price moved 10¢ or 20¢ in 10 seconds. Follow it, or bet against it | 16 |
| 4. Streak | The last 2 or 3 rounds had the same result. Follow it, or bet against it, 45–120 seconds into the round | 16 |
| 5. Bitcoin leads | Bitcoin has moved clearly since the start (1 or 1.5 times its usual move), while another coin's "Up" still costs 40–60¢. Buy that coin in Bitcoin's direction. Other coins only | 4 |
| 6. Cheap pair | Buy a side at 40¢ or less, then the other side once both together cost at most 95¢ or 90¢. If that never happens, keep the first | 8 |
| 7. Nervous market | Coin moves are 1.5 times bigger than usual: buy the 10–30¢ side. Or calmer than two thirds of usual: buy the 70–90¢ side | 8 |
| 8. Trade rush | At least 20 purchases in 20 seconds, three quarters of them on one side. Follow it, or bet against it | 8 |
| 9. Learning bots | Two models (a simple one and decision trees) study all of the signals above plus the time of day, and correct Polymarket's price. Buy at 2¢ or 4¢ expected profit. One bot for both market lengths | 8 |
| 10. Corrected formula (added, see below) | From 30 seconds after the start until 90 seconds before the end, buy when the fair chance beats the price plus fee by 4¢ or 8¢ | 8 |

That is 100 versions.

## How a purchase works

- The bot sees trades already recorded and coin prices up to the previous second.
- Recording takes about 3 seconds (measured earlier). The purchase is looked for from 4 seconds after the decision, which is about the speed of our live Fast bot.
- It pays what the next real buyer of that side paid within 3 seconds; if several paid in the same second, the highest price. If that is more than 1¢ above the price it had seen, there is no purchase, and it may try again later.
- One purchase per market and version. The same amount of money each time. Held to the result. The fee is charged.
- Prices must be between 3¢ and 97¢.

## Two stages

1. **Practice:** September and October. For each idea, take the version with the strongest evidence among those with at least 500 purchases. It sits the exam only if it made a profit in practice. The learning bots learn from 1 September to 10 October and are compared on 11 to 31 October.
2. **Exam:** 1 November to 23 December, once, on 39 data blocks that no second-by-second test has used. The learning bots learn again from all of September and October first.

**Pass mark.** All of these must hold:
1. Profit per dollar above zero by more than its margin of error. The margin is 99.5%, because up to ten ideas sit the exam. Bets ending in the same hour count as linked.
2. Above zero in November and in December.
3. Above zero in the 72 other November–December blocks (used before, but not for these ideas).
4. For the other coins: still above zero without the best coin.

A pass means "run it as a live dummy bot", not "start trading".

## Checks before the results count

- On made-up markets with perfectly fair prices, no version may find a profit.
- On made-up markets with a planted mistake, the test must find it.

## Changes made before any profit was calculated

- **How results are decided.** Compared with 60-second averages at both the start and the end, coin prices agree with 98 to 99% of real results. With single prices, as in the price-lag test, only 86 to 94% agree. The price-lag test's formula was therefore weaker than it should have been, so the corrected formula was added as idea 10.
- **Scoring of idea 6.** On fair made-up prices it showed a false loss, because a finished pair costs more than a single side. Its profit is now total profit divided by total money spent.
