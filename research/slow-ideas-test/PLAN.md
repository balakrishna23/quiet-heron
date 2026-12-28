# More tactics for slow markets: plan

Written on 28 December 2026, before running anything.

**Why here:** every fast-market idea failed because those prices are already good. Slow markets are the only place we found a small error. This asks whether other habits of the crowd leave errors there too.

**Data and simulated bot:** the same as the [slow-market test](../slow-market-test/PLAN.md). Once a day it looks at the first price paid for each outcome. If a tactic fits, it buys at the next price paid at least 60 seconds later, unless that is more than 1¢ higher. It holds to the result and pays the highest fee (0.05). One bet per market, outcome side and tactic. Markets at least 1 day old. Only "one of several" and "single yes/no" questions; no sports matches or coin prices.

## Tactics

| Tactic | The habit it bets on | Settings tried | Versions |
|---|---|---|---|
| **Bounce** | People overreact to news. Buy what has just fallen | Fell 10¢+ or 20¢+ since its last price, 1–3 days earlier; "Yes" or "No"; bought at 10–90¢ | 16 |
| **Follow** | News sinks in slowly. Buy what has just risen | Rose 10¢+ or 20¢+; the same settings | 16 |
| **Crowded question** | Hopeful buyers push all the "Yes" prices up together. When they add up to too much, buy "No" | "Yes" prices add up to 110¢+ or 125¢+; "No" bought at 25–90¢ | 4 |
| **Leader** | People like long shots and underpay for the favourite. Buy "Yes" on an answer at least 10¢ ahead of the next | Bought at 25–90¢ | 2 |
| **Runner-up** | The same habit: buy "No" on the second answer when the leader is at least 10¢ ahead | Bought at 25–90¢ | 2 |
| **Deadline** | "Will X happen by June?" usually takes longer than hoped. Buy "No" | "No" at 25–50¢, 50–75¢ or 75–90¢; single yes/no questions | 6 |

Each is tried with up to 30 days left and with more than 30 days left. Bounce and Follow are tried in both kinds of question. In total, 46 versions.

The bot knows only the past: the total, the leader and the gap use the other answers' prices from the 1–3 days before, never the same day.

## Two stages

1. **Practice:** markets created and bought before 1 May 2026. Keep versions with at least 300 markets from at least 50 events and a profit above zero. Take the strongest 8; if two share more than half their markets, keep the stronger.
2. **Exam:** markets created from 1 May 2026, bought by 31 October 2026, planned to end by 15 December 2026. Once.

**Margin of error:** grouped by event and by end week; the larger is used.

**Pass marks in the exam, all needed**
- Profit above zero by more than the 99.4% margin (8 versions).
- Above zero in both halves (bought May–July, and August–October).
- **It is new:** still above its 95% margin after removing every bet our main rule would also make.
- At most 2% of its markets without a result.

A pass then takes the real-money check of the slow-market test: $100 orders, at most a quarter of what was really sold at our price within 3 days. The profit per dollar must be above its margin there too.

**Known weakness:** we have used these exam months before, for other rules in the same markets. That makes a lucky pass more likely than the margins say. So a pass here earns a dummy bot with its own count on new markets, nothing more.
