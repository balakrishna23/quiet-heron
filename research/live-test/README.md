# Live dummy bets

**Paused on 28 December 2026, about 22:00, by the owner.** The records are kept. [How to switch it on](../../docs/0-THE-WHOLE-PICTURE.md).

Our rule on real prices, now, with pretend money. The rules are in [PLAN.md](PLAN.md).

- **See it:** open `live.html` in a browser (it refreshes itself), or `live-bets.csv` in Excel.
- **When:** every 10 minutes from 27 December 2026, 19:00. It looks for new bets once an hour.
- **What it reads:** Polymarket's public price feed. There is no login, wallet or order code. The feed opened normally from this PC; if that stops, the bot stops too, and it must not be made to work around a block.
- **Learning:** each bet records whether the learner would take it or skip it.
- **Fast learner:** every hour it records all live markets near our rule (about 700), guesses their next price move, and marks itself 3 and 24 hours later. It places no bets until it proves itself; the conditions are in the plan.
- **Side count:** what selling at 85¢ would have brought, on the same bets.
- **Deadline bot:** a second dummy bot with its own rule, record and verdict: [PLAN-DEADLINE.md](PLAN-DEADLINE.md). Its bets are in `deadline-bets.csv`.
- **Verdict:** only after 300 finished bets.

The permanent record is `%LOCALAPPDATA%\polymarket-tracker\live.db`, with a log beside it. Both Windows tasks are set up by [schedule.ps1](../slow-market-test/schedule.ps1), which also says how to stop them.
