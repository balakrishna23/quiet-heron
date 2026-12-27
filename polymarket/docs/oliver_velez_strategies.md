# Oliver Velez Trading Strategies

Reference file for all trading bots. These strategies are derived from Oliver Velez's teachings and apply across all markets and timeframes.

---

## Core Setup (Required on Every Chart)

- **Timeframe:** 2-minute chart (preferred) or 5-minute chart
- **Moving Averages:** 20-period SMA (short-term trend) + 200-period SMA (long-term trend). Always both. Simple, not exponential.
- **8-to-12 Bar Theory:** Average trade lasts 8–12 bars. On 2-min chart = ~16–24 minutes.

---

## Strategy 1: Trend Following with the 20 SMA

**Source:** "Why the 2-Minute Time Frame Is Superior for Short-Term Strategies"

### Three Market States

| State | Description | Action |
|-------|-------------|--------|
| **Narrow** | 20 SMA and 200 SMA are close together and flat | Wait — coiling phase, setup is brewing |
| **Trending** | 20 SMA angling away from 200 SMA | Trade with the trend direction |
| **Wide** | 20 SMA and 200 SMA far apart | Stop trading — move is exhausted |

### Power Trend (45-Degree Angle)
- When the 20 SMA moves at roughly a 45-degree angle, this is a **Power Trend**
- In an uptrend Power Trend: take every "red bar takeout" (green bar takes out the high of a red bar) as a buy
- In a downtrend Power Trend: take every "green bar takeout" (red bar takes out the low of a green bar) as a short
- Power Trends are the easiest setups to ride for gains

### Rules
1. **Never fight the 20 SMA direction** — if 20 SMA points up, no shorts; if down, no longs
2. **Only enter at or near the 20 SMA** — never take entries far from it during a trending state
3. **Entry signals at/near 20 SMA:** Tail bar plays, Elephant bar plays, Color change plays
4. **Once wide, stop trading** — odds of plays working drop significantly in wide state
5. The best trades come from **narrow → trending** transitions

---

## Strategy 2: 25% Retracement Scalping

**Source:** "The Simplest Scalping Strategy I Use Daily"

### Retracement Probability Table

After a sharp move (drop or rally), the bounce-back probability:

| Retracement Level | Probability | Action |
|-------------------|------------|--------|
| 100% (full retrace) | 1 out of 10 | Never target this |
| 75% | 2 out of 10 | Too risky to target |
| 50% | 6 out of 10 | Profitable if you control downside |
| **25%** | **9 out of 10** | **Scalper's sweet spot** |

### Scalp Rules
1. Wait for a **sharp move** (strong drop or rally)
2. Enter counter-trend, targeting only a **25% retracement** of the move
3. Take profit at 25% and get out — don't get greedy
4. You'll be right 9 out of 10 times

### The 50% Rule: Scalp vs. Trade
This is the key insight for distinguishing when to scalp vs. when to hold:

- **Bounce stays BELOW 50%** → Expect new lows/highs. Only scalp for 25%.
- **Bounce goes WELL PAST 50%** → The next pullback will NOT make new lows/highs. That pullback becomes a **TRADE** (hold longer, expect more than 25% recovery). Entry: buy green taking out red on the pullback after the 50%+ bounce.

### How to Calculate
1. Measure the sharp move from start to end (100% range)
2. Calculate 25% and 50% levels of that range
3. Enter at the bottom/top of the move, target 25% retrace
4. Watch if the bounce exceeds 50% — if yes, next dip is a trade, not a scalp

---

## Strategy 3: The Bull/Bear 180

**Source:** "The Most Powerful Trading Tactic Of All Time"

### Bull 180 (Buy Signal) — 5 Criteria

1. **Fat red elephant bar** — bar's range is mostly solid red (not just a small body with long wicks)
2. **No additional red** follows the fat red bar — red stops immediately, no continuation
3. **Green bar immediately wipes out the entire range** of the red bar, surpassing its high
4. **Entry:** Buy 1 penny (or minimal amount) above the high of the red bar. Enter while green bar is still forming — do NOT wait for bar close
5. **Stop:** 1 penny below the low of the green bar. Risk = size of one green bar only

### Bear 180 (Short Signal) — Mirror Image

1. **Fat green elephant bar**
2. **No additional green** follows
3. **Red bar immediately wipes out all of the green**, breaking below its low
4. **Entry:** Short 1 penny below the low of the green bar (while red bar still forming)
5. **Stop:** 1 penny above the high of the red bar

### Two Locations (Space Concept)

| Location | What It Means | Profit Target |
|----------|--------------|---------------|
| **Near the 20 SMA** | Time to move AWAY from the 20 | Ride the move away (use 8 SMA as trailing stop) |
| **Away from the 20 SMA** | Time to SNAP BACK to the 20 | Target the 20 SMA as profit level |

**Key insight:** Stocks can get away from the 20 SMA, but they can't stay away. They always snap back.

### Size Filter
- If the 180 bars are **too gargantuan**, SKIP — the risk (stop distance) exceeds the potential upside
- Baby 180s (smaller bars) are fine — risk is smaller, reward-to-risk ratio is often better
- Regular-sized 180s are the sweet spot

### Dual Space Reversal
When price is separated from the 20 SMA AND the 20 SMA is separated from the 200 SMA = **dual space**. This is a high-probability reversal zone. Bet the opposite direction (back toward convergence).

---

## Strategy 4: Crash Into Support (88% Win Rate)

**Source:** "88% Trade Success: My Go-To Strategy!"

### The Setup
This is a "bread and butter" play with approximately 88% success rate. It works best in weak/bearish market environments.

### How It Works — The Wrecking Ball Concept
1. Price makes a **violent crash** (fat red elephant bar or series) into a major support level (200 SMA or narrow-state Fab Four zone)
2. The first crash **weakens the support at its foundation** — like a wrecking ball's first swing
3. Price **bounces** off support (the wrecking ball swings back)
4. The bounce fails (stays below 50% retrace of the crash), and price **crashes through support** — the second swing brings the building down

### Entry Rules
- **Initial entry:** Get into the crash bar no matter how late, but go LIGHT (e.g., 2 out of 5 lots). Reason: 50% of the time there's no bounce and the crash just continues — don't miss that money
- **Main entry (heavy):** On the bounce, wait for **red to take out green** (color change). Go HEAVY here. This is the highest-probability entry because the bounce into that tall wall of red almost never succeeds (like trying to climb the Tower of Babylon)
- **Why the bounce entry is so reliable:** The tall stack of red to the left means almost no bounce will retrace 100%. You have near-guaranteed failure of the bounce

### Micro Whale Structure
The play forms a **micro whale** pattern: Drop → Bounce → Drop through support. This happens in 2–6 minutes (versus a regular whale which takes 10–20 minutes).

### Stop Placement
- **Event stop:** Above the high of the entry bar (ideal)
- **Maximum stop:** If event stop is too large, use your max loss per trade. Place it in the **top third** of the bar
- If you can't get the stop in the top third, **skip the initial entry** and wait for the bounce add

### Profit Taking
- Use **profit zones** (layered limit orders at multiple levels below entry)
- Take partial profits at first target, hold remainder for extended move
- After the micro whale completes, close most of the position

---

## Strategy 5: The 86% Rule — Trading with the 20 SMA

**Source:** "How To Use 20 SMA (Simple Moving Average)"

### The Critical Statistic
A six-month study of all losing trades showed: **86% of all losses were trades taken AGAINST the direction of the 20 SMA.** Eliminating these trades alone would convert 86% of losing trades to winners or breakeven.

### Rules (reinforcing Strategy 1 with data)
1. **20 SMA rising → ONLY buy.** Ignore all red bars — they're temporary fakes
2. **20 SMA declining → ONLY sell/short.** Ignore all green bars — they're temporary
3. **20 SMA flat → be cautious.** This is a different regime
4. **Play surges** in the direction of the 20: Green surges when rising, Red surges when declining
5. **Play color changes** in the direction of the 20: Green taking out red (when rising), Red taking out green (when declining)

### The One Bar Loss Rule
- Your risk on any trade should be **one bar** — the entry bar
- Stop is placed at the opposite end of the entry bar
- This keeps losses tiny relative to potential gains

### Narrow vs. Wide (Reinforced)
- **Narrow state** (stock, 20 SMA, and 200 SMA all clustered): Most explosive moves originate here. This is where you play
- **Wide state** (stock far from 20, 20 far from 200): Game is over. No new entries
- Cycle: Narrow → Power surge → Wide → Done → Repeat

### Near/Away Oscillation
The market oscillates between near the 20 and away from the 20:
- Enter near the 20 → Take profits when away
- Enter near again → Profits away again
- This "near-away-near-away" rhythm is the core trading cycle

---

## Strategy 6: Live Execution Principles

**Source:** "How to Make $1,000 an Hour Trading the Market"

### Position Building (Staging In)
- Start with a **small "toe in the water"** position to get a feel for the stock
- If the position acts well, **quickly build to full size**
- If it doesn't act well, **cut the small loss** and move on
- This is NOT averaging down — it's building into a winning position

### Profit Taking (Staging Out)
- Take profits in **layers** as the move develops
- Use limit orders at multiple price levels below (for shorts) or above (for longs)
- Don't exit all at once — scale out

### Key Execution Wisdom
1. **Become a specialist:** Trade only 5–10 symbols. Develop intimacy with their tendencies and idiosyncrasies
2. **Don't fight the wiggles:** Novices react to every tick. Seasoned traders let the stock breathe
3. **$300–500 swings are neutral:** On a sizable position, small P&L fluctuations mean nothing. Don't react to noise
4. **Triangular formations** (20 SMA and 200 SMA converging): Time favors the side the 20 SMA is approaching from. Be aware of this when holding positions
5. **Target $1,000/hour as a benchmark.** If you can do this consistently in the first 1–2 hours, you have a great day
6. **Close positions when the setup thesis changes** — e.g., if a triangle forms that could break bullish and you're short, exit

---

## Risk Management Rules (Apply to All Strategies)

1. **Max daily loss:** $300 (on a $50K account = 0.6%). Stop trading for the day when hit.
2. **Max weekly loss:** $600. Stop trading for the week when hit.
3. **Your job is NOT to make money** — it's to stop the game when it's not working. The stock's job is to go up/down.
4. **Show me how you lose** — losses must be small, controlled, and disciplined.
5. **Responsible equity curve:** Account growth should be steady with shallow drawdowns, not wild swings.

---

## Applying to Crypto/Perps (Drift Bot Adaptation Notes)

These strategies were designed for equities but Oliver explicitly states they work across all markets. For the Drift perp bot:

- **Timeframe mapping:** Use 2-min or 5-min candles (already using 5m in PRIME scanner)
- **20 SMA / 200 SMA:** Apply to SOL, WIF, JUP perp charts
- **Bull 180 → LONG entry, Bear 180 → SHORT entry** (leverage at 2x per current bot config)
- **25% scalp:** After sharp moves on SOL/WIF/JUP, enter counter-trend targeting 25% retrace
- **Stop placement:** Use the 180 stop rules (below green bar for longs, above red bar for shorts) instead of fixed 3% stops
- **Space concept:** When price is far from 20 SMA, expect mean reversion. When near, expect continuation.
- **Power Trend filter:** Only take PRIME signals in the direction of the 20 SMA. If 20 SMA is declining, prioritize SHORT setups (aligns with existing bear regime rule).
- **Wide state filter:** If 20 and 200 are far apart, reduce position sizing or skip new entries.
