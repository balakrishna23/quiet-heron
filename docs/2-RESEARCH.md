# Research

Checked on 27 December 2026. This is not legal or tax advice.

## 1. India has blocked Polymarket

- A government (MeitY) advisory dated 25 April 2026 is reported to say Polymarket "has been blocked for access in India under section 69A" of the IT Act. Users lost access around 21–22 May. [CoinDesk](https://www.coindesk.com/markets/2026/05/22/india-cracks-down-on-prediction-markets-polymarket-goes-dark-kalshi-could-be-next), [Marketcalls](https://www.marketcalls.in/investment/is-polymarket-legal-in-india.html)
- The Online Gaming Act 2025 bans **offering or aiding** online money games: up to 3 years in prison, a fine of up to ₹1 crore, or both. Handling payments for them carries the same penalty. The summary lists no offence for simply playing. [PRS](https://prsindia.org/billtrack/the-promotion-and-regulation-of-online-gaming-bill-2025)
- Marketcalls adds that some states, such as Tamil Nadu, do punish players, and that sending money abroad for betting may break foreign-exchange (FEMA) rules.
- Polymarket's own restricted list does **not** include India, so its system may accept an order from India. That does not make the order legal in India. [Polymarket](https://docs.polymarket.com/api-reference/geoblock.md)

**Why it matters here:** the bot contains code (`polymarket_dns.py`) written to get around the block. Its comments say Polymarket is "geo-banned" in India. Building or running a bot for someone else might count as "aiding"; no source I found settles that. A lawyer should.

Not verified: I did not see the original advisory. Reports of the specific blocking order rely on an unnamed official.

## 2. Fees

Fee = shares × rate × price × (1 − price). Only the person taking an existing offer pays. [Polymarket](https://docs.polymarket.com/programs/fee-and-rebate-changes-november-2026)

| Market | Rate | Cost of a 50¢ bet, one way |
|---|---|---|
| BTC 5 and 15 minute | 0.05 | 2.5% |
| Sports, finance, tech, elections | 0.05 | 2.5% |
| Other crypto, economics, culture, weather | 0.01 | 0.5% |
| Geopolitics | 0 | 0% |

Buying at 50¢ and holding to the end, with a 1¢ worse fill, needs a **52.2%** win rate just to break even at the 0.05 rate. Selling early means paying the fee twice.

## 3. The exchange changed

- The new trading system went live on 28 April 2026. Old connection libraries no longer work, and the currency is now pUSD. [Polymarket](https://docs.polymarket.com/v2-migration)

- **Later changes, checked 27 December 2026:** the old data service ("Data API v1") was switched off on 2 November, new markets have moved to a new exchange contract in stages since 23 November, and the Python library `py-clob-client-v2` is now marked as outdated in favour of `polymarket-client`. What this means for us is in [the whole picture](0-THE-WHOLE-PICTURE.md). [Polymarket](https://docs.polymarket.com/changelog/predictions.md)

## 4. Does copy trading make money?

[Our own test](../research/copy-test/README.md) on 16.1 million bets found no reliable profit after fees. Outside evidence is mixed and mostly from companies that sell related tools.

| Study | Result |
|---|---|
| [Polbots](https://polbots.com/guides/does-polymarket-copy-trading-work), 1,039 wallets | Copies lost 6.1% in the later test period after costs. Wallets that had looked profitable lost 6.0% per copy afterwards |
| Polbots, 33 selected wallets, 30 days | Copiers made 3.8% when 1–2 minutes late, against 5.5% for the wallets copied. The wallets were already known to be good ones |
| [Tandem](https://dev.to/cyberpunkmetalhead/does-polymarket-copy-trading-work-what-the-data-shows-57i9), 126 copy bots | The bots lost $2,082 in total; perfect copies would have made $13,164. The author is building Tandem |

A separate [academic paper](https://arxiv.org/abs/2508.03474) estimates about $40 million of arbitrage profit on Polymarket in the year to April 2025. That is a different strategy from the ones in this project.

I found no independent, after-fee record of a small copy bot or a 5/15-minute crypto bot making money.
