# Problems and plan

Updated 27 December 2026.

## Where things stand

| Question | Answer |
|---|---|
| Does copy trading make money? | **Not in our test.** See below |
| Does anything else? | One rule passed out of everything we tested: buying "No" in slow markets. The profit is small and uncertain. See [research](../research/README.md) |
| Can the project's old profit claims be checked? | No. The trade databases are not available |
| Is the code safer to run? | Yes. The bugs below are fixed, except three that only affect real-money trading and two that make old test scores too good. The full bot has not been run |
| Legal position | The project team says this has been discussed and work can go ahead. No written advice is in this folder |
| Leaked secrets | The project team has chosen not to act on this for now. The risk remains |

## Is it profitable?

We tested copy trading on 16.1 million public bets. None of the 48 "copy the best wallets" versions made a reliable profit after fees. Sixteen clearly lost money. Method, results and limits: [research/copy-test](../research/copy-test/README.md).

| Claim in the project | What the evidence supports |
|---|---|
| "+18.9% return" (28–31 March) | 33 trades, 12 cents staked, a 2-cent profit. The true win rate could be anywhere from 44% to 75% |
| "+12% return, 61% wins" (174 copies) | Cannot be checked. Our much larger test, using similar but not identical rules, did not find this kind of profit |
| Top-ranked wallet, saved list from April | 4 trades, 4 wins. Far too few to trust |
| Project's own wallet study | Only 39 of 590 wallets (6.6%) made money |

**Other ideas.** We also tested waiting offers, chasing coin-price lags and wrongly priced fast markets. All failed. The lag result matters for the project's scalping bot, which is built on the same idea. [Ten more fast-market ideas](../research/fast-ideas-test/README.md) also failed, so we have stopped looking for a profit there.

## Bugs

| # | Problem | State |
|---|---|---|
| 1 | Copy traders placed real orders unless told not to | **Fixed**: practice mode unless `DRY_RUN=0` is set |
| 2 | Practice copy trader recorded some lost bets as $0 | **Fixed** and tested |
| 3 | Practice copy trader ignored fees | **Fixed**, using the highest rate (0.05) |
| 4 | Keys written in the files | **Removed from the files**; still in the history |
| 5 | Practice mode assumed every order fills | **Fixed**: an order counts only if real offers could have filled it |
| 6 | Wallet ranking assumed a 0.2% fee | **Fixed**: uses the real fee formula |
| 7 | The edge check compared the forecast with 50%, not with the price | **Fixed** and tested |
| 8 | A safety stop was so strict that it halted a winning strategy 96% of the time in simulation | **Fixed**: it now stops only when results are negative |
| 9 | The self-tuning loop kept searching until it found lucky settings | **Fixed**: settings must pass a final exam on data they have not seen |
| 10 | The restart script uploaded every changed file to GitHub | **Fixed**: off unless `AUTO_PUSH=1` is set |

### Second check, 27 December 2026 (evening)

An automatic scan of every Python file, then a reading of each suspicious place.

| # | Problem | State |
|---|---|---|
| 11 | Practice mode of the main copy trader crashed on every practice buy. Our own fix for bug 5 caused this | **Fixed** and tested by running the real function |
| 12 | Trades missed during a connection failure were never written to the "read again later" list | **Fixed** |
| 13 | The Claude helper always failed silently because a library was not loaded. With a key set, it will now make paid calls | **Fixed** |
| 14 | The stock signal in `perp_fbb.py` crashed whenever it found an entry | **Fixed** and tested, but see 20 |
| 15 | One of the votes in the combined signal (price history) was never counted | **Fixed** and tested. This changes that signal slightly |
| 16 | `polymarket_moe.py` used a setting that new scikit-learn versions have removed | **Fixed** |
| 17 | `agent_updown.py` crashes just before its first trade | **Left on purpose**: it has no practice mode, so fixing this would switch on real-money trading |
| 18 | The market buy in `polymarket_execution.py` leaves out buy or sell, so it is always refused | **Left on purpose**, same reason |
| 19 | After a login error, both copy traders keep the broken login until it is renewed on schedule | **Left**: real-money mode only |
| 20 | The stock strategy test (`perp_fbb.py`, line 163) looks one candle into the future, so its past results are too good. Live, the same signal can never fire | **Not fixed**: it needs a new rule and a new test. Do not trust its old results |
| 21 | Three tuning scripts (`polymarket_optim.py` and both copies of `feature_lab.py`) mix old and new data when they grade themselves, which flatters the score | **Not fixed**: do not use their scores as proof |
| 22 | Polymarket switched off the data service the copy traders use for account values, positions and activity (2 November 2026). It now answers "retired" | **Not fixed**: needs moving to the new service. Copy trading failed our tests, so this is not worth doing now |
| 23 | The trade collector does not know Polymarket's newest exchange contract, so it misses every trade in new-style markets | **Not fixed**, same reason |
| 24 | Our live tracker would have left a bet "waiting" for ever if its market ended at an in-between price | **Fixed** and tested on a real case. The daily tracker still has this gap; none of the 232 open bets can end that way |

Also known: the main copy trader wants a wallet key even in practice mode, and waits an hour if there is none. Five old scripts need files that are not in the repo: `edge_engine.py`, `helper_backtest.py`, `helper_backtest_v6_last24h.py`, `helper_trading.py` (partly) and `scripts/misc/test_feed.py`.

All 60 tests pass on Python 3.12. **Not tested:** the main copy trader, the wallet ranking and the self-tuning loop have not been run from start to finish, and nothing has been tried against the live website. A scan finds crashes, not wrong ideas or wrong numbers.

Changes to know about:
- Anyone running the copy trader live must now set `DRY_RUN=0`.
- The self-tuning loop now needs at least 7,000 rows of data.
- The older `agent_updown.py` still has no practice mode.

## Leaked secrets

These are in the old repo's GitHub history (not in `quiet-heron`, which starts clean), so removing the lines does not make them safe. Anyone with access to the repo can read them. No money should be put in either wallet.

| Secret | Where | Proper fix |
|---|---|---|
| Polymarket wallet key | `helpers/helper_close_losers.py`, commit `36d0ffe` | Use a new wallet |
| Solana wallet key (looks real) | `docs/deploy_to_local.md`, `docs/local_setup.md` | Same |
| Robinhood username and password | `.rh_env`, commit `4cf1153` | Change the password and check two-step login |

The Polymarket key was also displayed in the Claude session that produced this review, and the git history sits in a OneDrive folder. None of the secrets was used or tested.

## Plan

**Step 1: stop building** on copy trading and scalping as they work today. Better code will not fix ideas that lose after fees.

**Step 2: follow the one rule that passed, on paper.** **Paused since 28 December 2026, about 22:00.** When switched on, it runs by itself every day at 18:45, with [live dummy bets](../research/live-test/README.md) every 10 minutes; read [the report](../research/slow-market-test/tracker/report.md). The rule is frozen. Wait for 300 finished bets, which will probably take several months. The rule passes if profit per dollar is above zero by more than its margin of error.

**Step 3: only if step 2 passes, small real money.** Only where it is legal, from a new wallet, and only an amount you can afford to lose completely.

If step 2 fails, stop. Do not adjust the rule and count the same bets again.

Even if it passes, expect a small side return and not a salary. In simulations, $1,000 made about $15 a month.
