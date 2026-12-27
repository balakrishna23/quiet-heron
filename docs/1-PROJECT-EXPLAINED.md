# The project explained

## In one paragraph

Polymarket is a website where people bet on questions such as "Will Bitcoin be higher in 15 minutes?". A share costs between $0 and $1. It pays $1 if you are right and nothing if you are wrong. This project is a set of programs that try to place those bets automatically and profitably.

## The ideas it has tried

| Idea | How it works | What the project's own records say |
|---|---|---|
| Predict Up or Down | Uses price patterns and machine learning to guess the next 5, 15 or 60 minutes of BTC, ETH and SOL | The first version is recorded as "0/10 live trades won". Later notes call prediction "coinflip" |
| Scalping | Buys when Polymarket's price seems to lag Binance, sells minutes later | Notes say earlier profits came from assuming orders filled when they would not have |
| Copy trading | Finds wallets that win often and copies their bets | Described as the only idea that survived testing: +12% return, 61% wins over 174 copies. [Our own test](../research/copy-test/README.md) found no reliable profit |
| Stock futures on Hyperliquid (`perp_*`) | Follows short-term moves in stock-linked contracts | Labelled as still to be measured on paper |

## How copy trading works

1. **Collect.** One program reads every Polymarket trade from the Polygon blockchain.
2. **Rank.** Another scores each wallet. It uses a "Wilson score", a win rate that is marked down when there are few trades.
3. **Watch.** The main program follows the top 10 wallets.
4. **Check.** When one buys, the bot checks price, age of the signal, spread and other limits. An AI model can also veto the trade. If the AI is unavailable, the trade goes ahead.
5. **Copy.** It places an order of up to 10% of the account.
6. **Exit.** It sells at a profit target or stop, or waits for the result.

## Main parts

| Part | Files |
|---|---|
| Newer engine | `polymarket/polymarket/` (about 59,000 lines) |
| Copy trader | `polymarket_copytrade_main.py` |
| Trade collector | `polymarket_copytrade_chain_ingest.py` |
| Wallet ranking | `polymarket_copytrade_scorer.py`, `polymarket_copytrade_ml_scorer.py` |
| Practice copy trader | `polymarket_copymirror.py`, `polymarket_copymirror_measure.py` |
| Prediction bot | `polymarket_main.py`, `polymarket_model.py`, `polymarket_strategy.py`, `polymarket_risk.py` |
| Scalper | `polymarket_scalp*.py` |
| Coordinator and dashboards | `polymarket_mas.py`, `polymarket_dashboard_server.py` |
| Older bots | `agent_updown.py`, `agent_copy_trade.py` in the top folder |
| Scheduled jobs | `scheduled/` (15 written instructions for an AI assistant), `launchd/` (Mac start-up files) |

The older bots use a Polymarket connection library that Polymarket says stopped working in April 2026. Treat them as history.

## History

| When | What happened |
|---|---|
| March 2026 | Began as Solana trading bots (Jupiter, Drift), then moved to Polymarket |
| 28–31 March | First recorded run: 33 trades, about 12 cents staked in total |
| 1–2 April | Next session: account about $6, no wins, 3 losses |
| April | Copy trading and wallet ranking added |
| 28 April | Polymarket replaced its trading system; the newer engine was adapted |
| 22 June | First commit of the engine to this repo |
| 23–26 June | Copy trading merged into the engine; last engine update |
| 6 August | Everything reorganised into the current layout |
| 1 December | Last upload. It only changed the pointer to the missing `copytrade` folder |

## What is missing

- **The trade history.** The databases were never uploaded and are not available, so the +12% claim cannot be checked. We tested the idea on public data instead.
- **A Windows setup.** Start-up files and many paths are for one particular Mac.
- **A list of required packages.** There is no `requirements.txt`.

## How this review was done

I read the written reports, commit notes and core engine files, and searched the rest for specific risks. The code runs to more than 110,000 lines, much of it older copies of the same programs, so I did not read every line. No bot was started and no trade was placed.
