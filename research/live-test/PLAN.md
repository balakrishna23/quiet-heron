# Live dummy bets: plan

Written on 27 December 2026, before the first live bet (start: 19:00 IST the same day).

**Question:** does our rule work on real prices, right now, at the amounts really on sale?

**What the bot does.** It reads Polymarket's public price feed. It has no login, no wallet and no code that can send an order.

- Every hour it looks through all open markets. Every 10 minutes it checks the bets it already holds.
- It bets when all of these are true: one answer out of several; Yes/No; market at least 1 day old and planned to run at least 3 days; more than 30 days left; someone has traded it; "No" on sale at 50¢ up to (not including) 75¢; and the best buyer and seller are within 5¢ of each other.
- It "buys" only what is really on sale at that moment, up to 1¢ above the best price and up to $100. One bet per market, ever, held to the result.
- It charges the highest fee (0.05), even where the real fee is lower.

**Two bots on the same bets.** "Our rule" takes all of them. "Our rule + learning" skips those the newest model expects to lose. The model is learned again whenever new public results arrive, and never judges a bet made before it.

**Two groups**
- *New:* market created since 24 December 2026, as in the official test.
- *Existing:* markets already open when the bot started. We join these late, so they are not exactly what was tested.

**How to read it**
- The real score is finished bets. These bets take weeks or months. The verdict needs 300 finished bets and a profit above its margin of error.
- Until then, the early sign is whether prices move our way after we bet. It is a hint, not a result.
- A new bet starts slightly down, because of the fee and the gap between buyers and sellers. That is normal.

**The rule does not change on the way.** Anything learned goes into the learning bot, which is scored only on later bets.

## Fast learner (added 27 December 2026, 18:40, before the first live round)

Answers take weeks, so a second kind of learning uses price moves, which arrive every hour.

- Every hour it records all live one-of-several markets with "No" at 40–85¢, a gap of at most 10¢, at least 1 day old and more than 30 days left, whether or not we bet on them.
- It guesses how the price of "No" will move over the next 3 and 24 hours, using only moves already completed. It makes its first guesses after 400 completed moves.
- It marks each guess when the time comes. Score: the average move of its best fifth of guesses minus its worst fifth, with a 95% margin.
- **It places no bets.** It earns a dummy bot of its own only if the 24-hour score is above its margin after at least 14 days, and larger than the cost of buying and selling. Looking every day means a lucky day will come sooner or later, so earlier good days do not count.
- Small moves are not profit: the gap between buyers and sellers is often larger than a day's move.

## Two additions (28 December 2026, before any bet had finished)

They only count the same bets in another way. The rule, its bets and its verdict do not change.

**Side count: sell at 85¢.** In the [selling test](../sell-early-test/README.md), selling once "No" fetches 85¢ was the only early exit that passed its exam in real money (+9.3% ± 4.5 per dollar, against +7.4% for holding). In the older months it made no difference. So the live bot also notes what selling would have brought: at the first check where the best buyer pays 85¢ or more, it "sells" to the buyers within 1¢ of that price and pays the fee. Verdict with the main one, after 300 finished bets. Pass: more profit per dollar for each 30 days tied up than holding, by more than the 95% margin (whole events redrawn at random).

**Finished early is not typical.** Some answers are known long before the planned end, and those may lean one way. The verdict stays as written (300 finished bets), but the same score over only the bets whose planned end has passed will be shown beside it. If the two disagree, we trust the second.

**Prediction: quiet markets do better.** In the past data the rule earned +8.3% ± 4.2 per dollar where little was for sale (fills under $50) and only +1.7% ± 3.5 where our $100 order was mostly filled, which is what our live bets look like. So we predict that live bets in the quieter half of markets (by money traded before we bought) will earn more per dollar than those in the busier half. It is checked once, with the main verdict.
