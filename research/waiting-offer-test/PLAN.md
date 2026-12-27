# Waiting-offer test: plan

Written on 27 December 2026, before running the test. Changed once, after the practice stage and before the exam was opened: see the end.

**Question:** if a small bot places buy offers and waits, does it make money?

**The simulated bot**
- At a set time before a market ends (4 minutes, 10 minutes, 1 hour or 6 hours), look at the latest prices traded on each side.
- Offer to buy at the latest price sellers accepted, or 1¢ or 3¢ below it. Do this for both outcomes.
- The offer goes live 10 seconds later. It stays for 60 seconds, or for half of the time left.
- If filled, hold to the result. Waiting offers pay no fee. Rebates are ignored.
- No offer if either side has not traded recently, or if the price is outside 5–95¢.

**When an offer counts as filled**
- Strict (used for the pass mark): only if someone later sold at a price *below* our offer. Our offer must then have been taken first.
- Hopeful (for information only): if someone sold at our price or below, as if we were first in the queue.

**Rules compared:** 4 times × 2 durations × 3 offer prices × 4 price bands (all, 5–40¢, 40–60¢, 60–95¢) × 3 market families (all, crypto, other) = 288.

**Two stages**
1. Practice: 1 September to 31 October. Pick the 5 best rules by strength of evidence (average ÷ error), each with at least 1,000 fills.
2. Exam: 1 November to 23 December, on data blocks not used in the copy test. Only those 5 rules sit it, once.

**Pass mark.** A rule passes only if, with strict fills, all of these hold in the exam:
1. Average profit per $1 is above zero by more than its 99% margin of error (99% because five rules are tried).
2. It is above zero in November and in December separately.
3. It is still above zero after removing its best market type (types: BTC 5/15-minute, other crypto, weather, everything else).

**What we do with the answer**
- A rule passes: build a practice version.
- Passes only with hopeful fills: undecided. It depends on queue position, which this data cannot show.
- Nothing passes: drop the idea in this simple form.

## Change made after practice, before the exam

**Why:** in practice, no rule was reliably profitable and most clearly lost. A check on practice data showed the main cause: the bot left an old offer up while fast markets fell through it. Real traders update their offers, so a bot that never does is not a fair test.

**What was added:** a second bot that refreshes its offer every 5 or 20 seconds, with a 2-second delay.
- It starts at the same four times and works for half of the time left. It stops after its first fill for each outcome.
- An offer that would trade at once is not sent.
- Same offer prices, price bands, market families, fill definitions and pass mark. This gives another 288 rules.
- The 5 best refreshing rules from practice also sit the exam, alongside the 5 best original rules.
- Ten rules now sit the exam, so the margin of error is raised from 99% to 99.5% for all of them.

**Note on strict fills:** they are harsh by design, because they count only the times the price went past us. The true result lies between strict and hopeful.
