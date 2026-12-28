# The whole picture

Written 27 December 2026, updated 28 December. Read this first: how Polymarket works, how our work fits together, where everything is, and what the evidence says.

## 1. How a bet works on Polymarket

1. **A question** has Yes and No shares. Each costs between $0 and $1. The winner pays $1.
2. **You sign an order.** Every order is a limit order: "buy at this price or better".
3. **Polymarket's computer matches it** with someone else's order. If nobody matches, it waits in the list.
4. **The Polygon blockchain settles it.** That is why every trade is public, and why we can test ideas on real history.
5. **The result.** For most questions, someone proposes the answer and others have 2 hours to object. A disputed answer takes 4 to 6 days. Coin "Up or Down" markets settle automatically from an average price.
6. **You are paid.** Usually $1 or $0. A cancelled event can pay 50¢, or its last fair price, such as 30¢.

**Two kinds of trader:** a *taker* accepts a waiting offer and pays the fee. A *maker* leaves an offer waiting and pays none.

**Several possible answers:** in "Which company will…?" only one answer can win. Holding "No" on one answer is worth the same as holding "Yes" on all the others.

Sources: [order lifecycle](https://docs.polymarket.com/concepts/order-lifecycle.md), [resolution](https://docs.polymarket.com/concepts/resolution.md), [several answers](https://docs.polymarket.com/concepts/negative-risk.md), [last fair price](https://docs.polymarket.com/concepts/last-fair-market-price.md), [fees](https://docs.polymarket.com/trading/fees.md).

## 2. What runs on this PC

**Nothing right now.** All four tasks were switched off on 28 December 2026, about 22:00. Their records are kept. The table shows what each one does when switched on.

When they stopped, the main rule had 284 open bets and the deadline bot 419, none finished. The first are due on 27 and 30 January 2027. The 15-minute coin bots were losing about 21–43¢ per dollar, while the coin toss lost about 1¢.

To switch them back on, in PowerShell: `Get-ScheduledTask Polymarket* | Enable-ScheduledTask | Start-ScheduledTask`. Open bets can still be marked later. Bets that would have been found during the pause are missed, and so are price moves.

All of it uses pretend money and public prices. No wallet, login or order code.

| Windows task | When | What it does | See it |
|---|---|---|---|
| `PolymarketLiveDummyBets` | Every 10 minutes | **Main rule** on live prices, the deadline bot, a "sell at 85¢" side count and the fast learner | `research/live-test/live.html` |
| `PolymarketPracticeTracker` | Daily, 18:45 | Main rule on the public record; marks answers; the learner studies them | `research/slow-market-test/tracker/report.md` |
| `PolymarketFastDummyBets` | Always on | Three 15-minute coin bots | `research/fast-test/fast.html` |
| `PolymarketStreamDummyBets` | Always on | The Fast bot, with live price streams | `research/fast-test/stream.html` |

**The main rule:** in a question with several possible answers, buy "No" at 50–75¢, when the market is at least 1 day old and has more than 30 days left. Hold to the end.

**The deadline bot (since 28 December):** on "Will X happen by [date]?" with more than 30 days left, buy "No" at 75–90¢. It has its own record and verdict: [plan](../research/live-test/PLAN-DEADLINE.md).

## 3. Where everything is

| Place | What is there |
|---|---|
| `docs/` | This page, the project explained, outside research, problems and plan |
| `research/` | Every idea tested: plan, scripts, result. Start with `research/README.md` |
| `polymarket/` | The project's code from GitHub. Older bots at the top, newer engine in `polymarket/polymarket/`. Our fixes are listed in [CHANGES.md](../CHANGES.md) |
| `telegram/` | Optional phone chat, not connected |
| `tools/` | Updates the public GitHub copy, `balakrishna23/quiet-heron` |
| `.claude/skills/` | Skills used for checking tests |
| `%LOCALAPPDATA%\polymarket-tracker\` | The permanent records (about 0.8 GB): `live.db`, `fast.db`, `stream.db`, the lesson book, logs, and the Python the bots use. **Do not delete** |

## 4. What the evidence says

| Finding | Our tests | Outside evidence |
|---|---|---|
| **Most people lose** | – | About 69% of 2.4 million users lost. The top 1% of winners took 76.5% of the profits ([Akey and others](https://www.carf.e.u-tokyo.ac.jp/wp/wp-content/uploads/2026/06/260714_polymarket.pdf)) |
| **Copying winners fails** | 48 versions, none reliable | A live copy test in October 2026: 20 real purchases lost $3.04. The $44 paper profit came from one trade ([Jia and Sun](https://arxiv.org/pdf/2610.34754)) |
| **Fast markets are priced well** | 136 rules in two tests, none passed | We found no independent proof of a small bot winning there |
| **Shares at 50–75¢ are a little too cheap** | Main rule: +7.4% ± 6.0 in the exam, +1.0% ± 3.9 on older data | Across 588 million trades, shares bought at 50–99¢ won more often than their price implied. The biggest gap was near 60¢ ([Cardozo and Rivero-Wildemauwe](https://arxiv.org/pdf/2609.12878)) |
| **"No" in questions with several answers** | The same rule | A separate backtest: +27.7% for sports season questions at 45–65¢, but about zero (+0.5% ± 16) for non-sports ones, and weaker when bought later ([GitHub](https://github.com/sterlingcrispin/nothing-ever-happens/issues/11)) |
| **"No" everywhere** | Not a rule of ours | Fails: one test on the most traded markets lost 7¢ per $1 ([GitHub](https://github.com/jpcpais01/AGI-Trading-Bot/pull/47)) |
| **Makers beat takers** | Our two waiting-offer tests failed: small slow offers were filled mostly when wrong | True on average, on both Polymarket and Kalshi ([Becker](https://jbecker.dev/research/prediction-market-microstructure)) |

These studies partly use the same public trades as we do, so they support our result but are not fully separate proof.

**What our main rule really earns.** Counted by the money that was really on sale, it made **+3.2% ± 3.3** per dollar over both periods. Fills under $50, in quiet markets, made +8.3% ± 4.2. Fills of $50–100, like our live bets, made +1.7% ± 3.5. Part of the higher figures above came from odd cheap trades nobody could have copied ([details](../research/sell-early-test/README.md)).

**Where our rule's past profit came from** (looked at after the test, so for understanding only):
- It was above zero in every group we checked: sports and not sports, new and old markets, every price band, in both periods.
- That is with every bet counted equally. With $100 orders, several older groups lost.
- So the edge, if real, is broad but lives in **small bets**. Half of these markets had under $44 for sale at our price over three days.

## 5. How it fits together

1. Prices are good where many professionals trade: fast coin markets and very popular questions.
2. They are less good where money is stuck for weeks and only small amounts fit. Professionals have little reason to go there.
3. In those places people seem to pay too much for "Yes, it will happen". This is our best explanation, not a proven one.
4. So speed does not help us. Patience, many small bets and low costs do.
5. The same thing that creates the edge limits it: it cannot grow into large money.

## 6. What has changed at Polymarket

| Change | Effect on us |
|---|---|
| Old data service switched off on 2 November 2026 | The project's copy trader asks it for account values and activity, so those parts fail. We checked: it answers "retired" |
| New exchange contract, in stages from 23 November | The project's trade collector does not know it, so it misses every trade in new-style markets. Our bots see both kinds |
| Fees simplified on 20 November: 0.05, 0.01 or 0 | We charge ourselves 0.05 on every main-rule bet. 120 of our 232 open bets would really pay 0.01, so our score is slightly too strict |
| Holding reward raised to 5% a year on some long markets, 9 December | 6 of our 232 bets are in such markets. Not counted in our score |
| Some cancelled events now pay their last fair price | Our live tracker now understands this. The daily one does not yet and would leave such a bet "waiting" |

Source: [Polymarket's change log](https://docs.polymarket.com/changelog/predictions.md).

## 7. What would change our mind

- **The main rule is real** if 300 new finished bets show a profit above the margin of error.
- **It is not** if they do not. Then we stop, and do not adjust the rule to fit.
- **Watch for:** profit only in tiny bets, only in sports, or fading over time.

## 8. What we do not know

- Whether the deadline bot's edge is real. It was the best of 54 tries and passed by a hair.
- Whether the main rule works from now on. None of its live bets have finished.
- Whether real orders would fill like our pretend ones.
- Whether you may legally do this. India has blocked Polymarket; see [2-RESEARCH.md](2-RESEARCH.md).
