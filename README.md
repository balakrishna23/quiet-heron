# Polymarket bot: start here

Set up on 27 December 2026.

**Status: do not trade real money with this yet.** We tested many ideas on public data. All failed, including copying winning wallets, except one: buying "No" in slow markets. Its profit is small and uncertain, so it was being followed on paper first. **All dummy bots were switched off on 28 December 2026, about 22:00;** no slow-market bet had finished, so there is no verdict yet. See [research](research/README.md).

| Read | What it covers |
|---|---|
| **[docs/0-THE-WHOLE-PICTURE.md](docs/0-THE-WHOLE-PICTURE.md)** | **Start here:** how Polymarket works, what runs on this PC, where everything is, what the evidence says |
| [docs/1-PROJECT-EXPLAINED.md](docs/1-PROJECT-EXPLAINED.md) | What the project does, its history and its parts |
| [docs/2-RESEARCH.md](docs/2-RESEARCH.md) | Law, fees, exchange changes and outside evidence, with sources |
| [docs/3-PROBLEMS-AND-PLAN.md](docs/3-PROBLEMS-AND-PLAN.md) | Problems found, what was fixed, what to do next |
| [docs/4-SET-UP.md](docs/4-SET-UP.md) | How to run it on a new PC, check it and stop it |
| **[CHANGES.md](CHANGES.md)** | **Every change from the old project, file by file** |
| [research](research/README.md) | Every idea tested, with results, limits and scripts |

## What is in this folder

| Folder | What it is |
|---|---|
| `polymarket/` | The old project (`spandan-amanaganti/polymarket`, commit `36d0ffe`) with our fixes |
| `polymarket/polymarket/` | The newer engine. From commit `e43dc9a`, with our fixes. In the old repo this folder arrives empty |
| `.claude/skills/` | Eight skills chosen for this project |
| `docs/` | The documents above |
| `research/` | The tests and the live dummy bots |
| `telegram/` | Optional phone chat, not connected |
| `tools/` | Updates the GitHub copy, after checking it for keys and passwords |

**Two copies.** The public GitHub repo `balakrishna23/quiet-heron` is the clean copy. The working folder on the PC is where the bots run; inside it, `polymarket/` still points to the old repo, with our fixes on a local branch called `safety-fixes`. Nothing was pushed to the old repo.

To update GitHub after changes: `python tools/publish.py "what changed"`.

## Run the tests

Use Python 3.12 or newer; nine files do not load on 3.11. The engine expects to live in a folder called `agents/polymarket`, so copy it there first (Git Bash):

```bash
mkdir -p ~/pm-test/agents && cp -r polymarket/polymarket ~/pm-test/agents/ && cd ~/pm-test
py -3.12 -m venv venv
./venv/Scripts/python -m pip install -r "$OLDPWD/requirements-engine.txt"
./venv/Scripts/python -m pytest agents/polymarket/tests -q
```

Expected: 60 passed. The tests need no wallet and place no orders.

## Skills

| Skill | Use it for | Source |
|---|---|---|
| `backtest-audit` | Checking a profit claim before believing it | aperiodic-io/quant-skills `38c54aa` |
| `lookahead-audit` | Finding tests that peek at the future | same |
| `overfitting-control` | Telling luck from skill after many attempts | same |
| `performance-metrics` | Correct return and risk figures | same |
| `execution-tca` | Measuring what each trade really cost | same |
| `prediction-market-strategy` | Which prediction-market ideas survive testing | agiprolabs/claude-trading-skills `981e1d7` |
| `prediction-market-live-ops` | Safety rules for running a live bot | same |
| `walk-forward-validation` | Testing on data the model has not seen | same |

Both sources use the MIT licence (copies in `.claude/skills/_licenses`). `prediction-market-strategy` says Polymarket has no taker fee; that is out of date, so use the fees in `docs/2-RESEARCH.md`.

Left out on purpose: Polymarket's own `agent-skills` and the `polymarket-api` skill, because both still describe the exchange as it was before April 2026. The `work-portfolio` repo has no trading skills; its useful general ones (`eli5`, `webapp-testing`) are already installed on this PC.
