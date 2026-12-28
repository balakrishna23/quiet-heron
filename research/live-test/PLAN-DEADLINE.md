# Deadline bot: plan

Written on 28 December 2026, before its first bet. Dummy bets only: public prices, no login, no wallet, no order code.

**Question:** do people overpay for "Yes" on "Will X happen by [date]?" when the date is still far away?

**Where it comes from:** the [slow-market tactics test](../slow-ideas-test/README.md). Of 46 versions, this was the only one to pass both the exam and the real-money check, and only just: +6.9% ± 6.8 per dollar at $100 orders.

**What we expect:** less than that. It was the best of many tries, on months we had used before, and plain "No" bets at the same prices did almost as well in practice. About zero to +5% would not surprise us.

**When it bets.** All of these must be true: a single yes/no question; the question names a deadline ("by June 30", "before 2027"); not a sports match or a coin price; market at least 1 day old and planned to run at least 3 days; more than 30 days left; someone has traded it; "No" on sale at 75¢ up to (not including) 90¢; buyer and seller within 5¢ of each other.

**How it bets.** Exactly like the main live bot: only what is really on sale, up to 1¢ above the best price and up to $100, one bet per market, held to the result, highest fee (0.05). It looks once an hour, in the same scan.

**Verdict:** after 300 finished bets. Pass: profit per dollar above zero by more than its 95% margin, with bets in the same event or ending in the same week counted as linked. Good stretches before that do not count, and nothing changes on the way.

**Correction to the verdict (28 December 2026, 19:30, before any bet had finished).** A "Yes" can finish early, but a "No" has to wait for the date. So the first finished bets will be mostly losses, even if the idea works. In the older months, bets whose date was still ahead showed −21.6%, against +2.8% for those whose date had passed. Therefore:
- The verdict counts only bets whose planned end has passed, won or lost: the first 300 of them.
- The page shows that score. Losses that came early are shown beside it, and they count once their date passes.

With this fair way of counting, the past data gives +3.6% ± 3.2 per real dollar over 2,308 questions. That is our best guess, so about 3% and not 7%.

**It has its own record** (`deadline.db`) and never touches the main rule's bets or verdict.
