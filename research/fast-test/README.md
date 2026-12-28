# 15-minute dummy bots

**Paused on 28 December 2026, about 22:00, by the owner.** The records are kept. [How to switch it on](../../docs/0-THE-WHOLE-PICTURE.md).

Pretend bets on "Up or Down in 15 minutes" for eight coins, with real prices. The rules are in [PLAN.md](PLAN.md). This score is kept apart from the main rule's.

- **See it:** open `fast.html` in a browser (it refreshes itself), or `fast-bets.csv` in Excel.
- **Three bots:** a formula, a learner, and a coin toss for comparison.
- **The Fast bot:** a separate program with live price streams that watches all the time. Open `stream.html`. It scores each chance at three speeds, so it shows what speed is worth. Rules: [PLAN-FAST.md](PLAN-FAST.md).
- **Learning:** the learner starts betting after 300 finished looks (about 3 hours) and learns again after every 15-minute round.
- **Verdict:** after 1,000 finished bets per bot. We expect a loss: every 15-minute rule we took to an exam lost money.
- **Limits:** coin prices come from Binance, while the markets settle on Chainlink. The bot's pretend orders cannot move the market, so real results would be slightly worse.

[schedule.ps1](schedule.ps1) starts both programs and says how to stop them. The permanent records are `fast.db` and `stream.db` in `%LOCALAPPDATA%\polymarket-tracker`.

**Repair, 27 December 2026, 23:10:** the first look of the 22:45 and 23:00 rounds came 25 and 22 seconds late, although the plan's limit is 20. The bot was probably waiting on an old, dead internet connection. Fourteen coin-toss bets came from those looks; Formula made none there. Every look now starts on new connections, and late looks are skipped. No setting changed.

**Repair, 27 December 2026, 23:32 (Fast bot):** the formula needs coin prices from the minute before a round starts. The bot was started after the 23:00 round began, and connection cuts at 23:19 and 23:29 spoiled the next two rounds, so it had made no bets. After every new connection it now reads the missed seconds from Binance's public price history. This was changed before its first bet. No setting changed.
