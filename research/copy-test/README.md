# Copy-trading test

**Question:** if a bot copies the best Polymarket wallets, does it make money after fees?
**Answer:** not in this test. None of the 48 "copy the best wallets" versions made a reliable profit.

Run on 27 December 2026 with public blockchain data. No wallet, account or access to the Polymarket site is needed.

## How it worked

1. Take 16.1 million bets by 216,322 wallets in 325,105 markets, 1 September to 23 December 2026.
2. Rank wallets using past results only.
3. Copy the best ones over the following week (or day), from 1 October to 18 December.
4. Pay the real next price 5 or 60 seconds later, plus the fee. Skip the bet if the price has risen more than 2 cents.
5. Hold to the result, then count the profit.

The 48 versions are 6 ways of choosing wallets, 2 delays, 2 price ranges and 2 re-ranking speeds. Eight more rows in the results copy every active wallet, as a comparison.

## Results

Profit per $1 bet, after fees. "±" is the 95% margin of error.

| What was copied | Bets | Result |
|---|---|---|
| Best result of all: win-rate top 200, 40–55¢, 5s late | 1,963 | +1.3% ± 5.5 (could easily be luck) |
| The bot's rule (win-rate top 10), all prices, 5s late | 4,524 | −0.4% ± 1.2 |
| Win-rate top 50, all prices, 5s late | 29,649 | −0.5% ± 0.8 |
| Profit top 200, 40–55¢, 5s late | 101,483 | −1.2% ± 0.9 |
| Every active wallet, all prices, 5s late | 4,864,672 | −2.6% ± 0.5 |

Three of the 48 were above zero, none by more than its margin of error. Sixteen clearly lost. None made money in both halves of the period. These are the weekly re-ranked versions; the full table is in `results.txt`.

**Why it fails:** past winners mostly do not stay winners. The link between one month's profit and the next was close to zero (0.048). The fee then removes what little is left.

## A lead: waiting offers

Some people take an existing offer and pay a fee. Others place an offer and wait, and pay no fee.

| Group, 1 November to 23 December | Result |
|---|---|
| Everyone who takes offers | −1.6% ± 0.4 |
| Everyone who waits | +0.3% ± 0.6 |
| The 50 best waiters of September–October | +2.5% ± 1.0 |
| Same 50, without the most profitable one | +2.0% ± 1.1 |
| Same 50, November only | +3.2% ± 1.3 |
| Same 50, December only | +1.2% ± 1.7 |

This is a reason to test, not proof of profit. These are the wallets' own results. A new bot may be behind them in the queue, or get filled mostly on the bets that lose.

## Is the test sound?

- Prices matched real results: shares near 40¢ won 40.1% of the time.
- A rule that cheats by seeing the future made +49%, so the test can find a profit when one exists.
- 200 random wallets lost 1.1% ± 1.8 before fees, which is what luck should look like.

## Limits

- It uses about one-third of the data blocks in the period, and only bets made in a market's last 24 hours.
- It counts each wallet's first buy in a market and holds to the end. It does not include early selling, the AI check or the bot's other filters.
- It ignores the effect of the bot's own orders on the price.
- Fee groups are approximate: everything that is not crypto or weather is charged the highest rate.
- It does not repeat the project's own "174 copies, +12%" record, because that data is missing.

## Run it again

From this folder, in Git Bash. The downloads need several GB of internet traffic; about 170 MB is kept.

```bash
py -m venv venv
./venv/Scripts/python -m pip install numpy pandas pyarrow fsspec aiohttp requests
./venv/Scripts/python markets.py
./venv/Scripts/python extract.py 2 1180:1433:3 3600
./venv/Scripts/python extract.py 2 1331,1332 600
./venv/Scripts/python analyse.py > results.txt
./venv/Scripts/python who_wins.py
./venv/Scripts/python maker_check.py
./venv/Scripts/python sanity.py
```

In `extract.py`, the numbers are: programs to run at once, data blocks, time limit in seconds. If it stops early, run the same line again and it carries on.

| File | Purpose |
|---|---|
| `markets.py`, `extract.py` | Download the data |
| `analyse.py` | Main test; writes `results.csv` |
| `who_wins.py`, `maker_check.py`, `sanity.py` | Extra checks; saved output is in `checks.txt` |

Data: [SII-WANGZJ/Polymarket_data](https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data), version `v2026-12-24`, MIT licence.
