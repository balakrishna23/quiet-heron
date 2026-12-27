# What changed from the old project

**Old project:** `spandan-amanaganti/polymarket`, at commit `36d0ffe` (1 December 2026), with its engine at commit `e43dc9a`.
**This project:** the same code with 24 problems recorded (17 fixed), plus tests, research, live dummy bots and new documents. Work done 27–28 December 2026.

## See the exact differences

The history starts with the old project, so GitHub can show every changed line:

| Compare | Link |
|---|---|
| Changes to the old code only | [old-project...code-fixes](https://github.com/balakrishna23/polymarket-lab/compare/old-project...code-fixes) |
| Everything | [old-project...main](https://github.com/balakrishna23/polymarket-lab/compare/old-project...main) |

## At a glance

| | Old project | This project |
|---|---|---|
| Real orders | The copy traders placed real orders unless told not to | Practice mode unless `DRY_RUN=0` is set |
| Practice results | Too good: every order "filled", fees left out or too low, some losses recorded as $0 | An order counts only if real offers could fill it; real fee formula; losses recorded |
| Keys and passwords | A wallet key and what looks like another in the files; a password in the history | Removed from the files, and the old history is not included |
| Engine | A link to a second repo that arrives empty in a normal copy | Included as normal files in `polymarket/polymarket/` |
| Engine tests | 41 test functions | 53 test functions (60 checks when run) |
| Proof that an idea works | Claims that could not be checked | Every idea tested on public trades, with rules written first |
| Main idea | Copy winning wallets | Buy "No" in slow markets with several answers, on paper |
| Live running | Start-up files for one particular Mac | Four Windows dummy bots, no wallet or login |
| Documents | Set-up notes for a mix of older bots | [Start here](README.md) and [the whole picture](docs/0-THE-WHOLE-PICTURE.md) |

## Changes to the old code

### Safety

| File | Before | Now |
|---|---|---|
| `polymarket/agent_copy_trade.py` | `DRY_RUN = False`: real orders | Practice unless `DRY_RUN=0` |
| `polymarket/polymarket/polymarket_copytrade_main.py` | Real orders unless `DRY_RUN=1` | Practice unless `DRY_RUN=0`; the pay-out step obeys the same switch |
| `.../polymarket_copytrade_poly_adapter.py` | Same | Same fix |
| `.../deploy/pm_restart.sh` | Every restart uploaded all files, new ones included, to GitHub | Off unless `AUTO_PUSH=1`, and never adds new files |
| `polymarket/helpers/helper_close_losers.py` | Contained a wallet key | Key removed; read from the environment |
| `polymarket/docs/deploy_to_local.md`, `local_setup.md` | Contained what looks like a real Solana key | Placeholder |

### Honest results

| File | Before | Now |
|---|---|---|
| `.../polymarket_copytrade_main.py` | Practice buys always filled | They fill only from the offers really on sale, with the fee |
| `.../polymarket_copytrade_paper_fill.py` | – | New: works out that fill |
| `.../polymarket_copymirror.py` | Some lost bets were closed at the buying price ($0 loss); no fees | Uses the final result, stays open if there is none yet, and charges fees |
| `.../polymarket_copytrade_ml_scorer.py` | 0.2% fee | Real formula: shares × 0.05 × price × (1 − price) |
| `.../polymarket_strategy.py` | Compared the forecast with 50% | Compares it with the market's price |
| `.../polymarket_risk.py` | A stop rule halted a winning strategy 96% of the time in simulation | Stops only when the last 50 trades lost money on average |
| `.../polymarket_evolution_loop.py` | Kept searching until lucky settings appeared, then used them | Settings must pass a final exam on the newest 20% of the data |

### Crashes and silent failures

| File | Before | Now |
|---|---|---|
| `.../polymarket_copytrade_chain_ingest.py` | Missed trades were lost, because the "read again later" list pointed to a name that did not exist | Written beside the script |
| `.../polymarket_copytrade_llm_client.py` | The AI helper always failed silently: a library was not loaded | Loaded. With a key set, it now makes paid calls |
| `.../perp_fbb.py` | Crashed when it found an entry | Fixed; its old test results are still not to be trusted |
| `.../polymarket_conviction.py` | The price-history vote was never counted (wrong setting name) | Counted |
| `.../polymarket_moe.py` | Used a setting that new scikit-learn versions removed | Setting dropped |

### New tests for the engine

`test_copymirror_settlement.py`, `test_honest_accounting.py`, `test_no_crash.py`, `test_paper_copy.py`, in `polymarket/polymarket/tests/`.

## New parts

| Part | What it is |
|---|---|
| [`research/`](research/README.md) | Every idea tested: plan, scripts, results and limits |
| [`research/live-test/`](research/live-test/README.md) | The main rule on live prices, every 10 minutes |
| [`research/slow-market-test/`](research/slow-market-test/README.md) | The study behind the main rule, and the daily tracker |
| [`research/learning-test/`](research/learning-test/README.md) | The answer book and the learning bot |
| [`research/fast-test/`](research/fast-test/README.md) | 15-minute coin bots, including one with live price streams |
| `telegram/` | Optional phone chat. Not connected |
| `tools/` | Updates this repo, after checking it for keys and passwords |
| `docs/` | The whole picture, project explained, outside research, problems and plan |
| `.claude/skills/` | Eight open-source skills for checking tests (MIT licence) |
| `requirements-engine.txt`, `research/requirements.txt` | The exact library versions used. The old project had no such list |

## Known problems left alone

- **Real-money parts:** `agent_updown.py` has no practice mode and crashes before its first trade; the market buy in `polymarket_execution.py` leaves out buy or sell; both copy traders keep a broken login after an error. Fixing these would switch on real trading of ideas that failed.
- **Old test scores not to trust:** `perp_fbb.py`, `polymarket_optim.py`, both copies of `feature_lab.py`.
- **Out of date since the old project was written:** Polymarket switched off a data service the copy traders use, and its newest exchange contract is unknown to the trade collector.
- **`polymarket_dns.py` and `polymarket_copytrade_dns.py`** work around an internet block of Polymarket. The main copy trader switches this on when it starts. Do not run it; see [the legal notes](docs/2-RESEARCH.md).

The full list, numbered, is in [Problems and plan](docs/3-PROBLEMS-AND-PLAN.md).

## Left out of this repo

| What | Why |
|---|---|
| The old project's history | It contains a wallet key, what looks like another, and a password. Removing them from the files does not remove them from the history |
| The owner's email addresses, in three old files | Replaced with `OWNER_EMAIL` |
| Databases, logs, live web pages, the learner's lesson book | Large or changing every few minutes. They stay on the PC in `%LOCALAPPDATA%\polymarket-tracker` |
| `polymarket/copytrade/` | It was an empty link in the old project, and its target could not be found |

The first commit is therefore the old project with only those removals, plus a small file that keeps line endings the same. The key removals above are already in it, so they do not show in the comparison.

**The leaked keys are still in the old repo.** Treat them as public: do not put money in those wallets, and change that password.
