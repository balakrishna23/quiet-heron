# Slow-market test: plan

Written on 27 December 2026, before running the test.

**Question:** in markets that run for days or weeks, are some prices regularly wrong? A common claim is that people overpay for "Yes, something will happen", so that buying "No" pays.

**Why look here:** speed matters less, so a small bot is not racing professionals.

**Markets:** every market planned to run at least 3 days, except coin "Up or Down". Full public history up to 23 December 2026.

**The simulated bot**
- Looks once a day, at the first price paid that day for each outcome.
- If the market fits its rule, it buys at the next price paid at least 60 seconds later, unless that is more than 1¢ higher.
- It buys once per market and rule, then holds to the result.
- It pays the highest fee rate (0.05). Some of these markets charge less or nothing.

**Rules compared, all combinations of:**
- Type: any, one answer out of several, single yes/no question, sports match, coin price target.
- Outcome bought: first (usually "Yes") or second (usually "No").
- Price: 3–10¢, 10–25¢, 25–50¢, 50–75¢, 75–90¢, 90–97¢, or any.
- Market age: at least 1 day, or at least 7 days.
- Planned time left: any, under 7 days, 7–30 days, over 30 days.

**Two stages**
1. Practice: markets created before 1 May 2026, bought before 1 May 2026. Keep rules with at least 300 markets from at least 50 events. Pick the 10 strongest; if two share more than half of their markets, keep the stronger.
2. Exam: markets created from 1 May 2026, bought by 31 October 2026, with a planned end by 15 December 2026. Once, for those 10 only.

**Margin of error:** worked out twice, once grouping markets from the same event and once grouping markets that end in the same week. The larger one is used.

**Pass mark.** Profit above zero by more than its 99.5% margin (10 rules are tried), and above zero for markets bought in May–July and in August–October separately. If more than 2% of a rule's markets have no result yet, the result is only a lead.

**Not included:** money is tied up until each market ends, and a real order may move the price in quiet markets.

## Real-money check (written after the exam, before this check was run)

Four rules passed the exam. That exam only needed one later trade at our price, however small. This check asks whether a useful amount could have been bought.

- The bot sends a limit order at the exam's buying price and leaves it for 3 days.
- It can take at most 25% of the money that other people really spent on that outcome at that price or lower.
- Order sizes: $20, $100 and $500. The order can be partly filled. Unfilled money earns nothing and is not counted as a bet.
- Profit is measured per dollar actually spent, so well-filled bets count more.

**Pass mark, on the exam markets:** at $100 per order, profit per dollar above zero by more than its 98.75% margin (four rules are tried), using the larger of the two groupings.
