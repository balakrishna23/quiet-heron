# Patient-offer test: plan

Written on 27 December 2026, before collecting the data.

**Question:** does our rule do better if the bot offers to buy "No" a little cheaper and waits, instead of paying the asking price? Waiting offers pay no fee.

**The danger:** an offer may be filled mostly when "Yes" is about to happen. Waiting offers failed in fast markets for this reason.

**Bets:** the frozen rule's signals from January 2025 to October 2026 (the same list as the learning test).

**The bot:** at the signal it offers to buy "No" at 1, 2, 3 or 5¢ below the rule's buying price, for 3 or 14 days. That makes 8 versions. The offer is never moved. Whatever is filled is held to the result.

**When an offer is filled**
- *Strict (this one counts):* only when someone trades at a price better than ours, so our offer must have been reached. We get at most 25% of that money, up to $100 per bet.
- *Hopeful (for information):* the same, but trades exactly at our price count too.
- Trades in the first 60 seconds do not count.

**Two stages**
1. Practice: signals before May 2026. Pick the one version with the highest strict profit per dollar among those that spend at least $10,000.
2. Exam: signals from May to October 2026, once, for that version only. Only markets whose planned end had passed by 16 December 2026.

**Pass mark:** strict profit per dollar above zero by more than its 95% margin (larger of event and end-week grouping).

**Caution:** the exam months were already used to test the rule itself, so a pass here is a reason to try the patient version on live dummy bets, not proof.
