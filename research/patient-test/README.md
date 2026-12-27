# Patient-offer test

**Question:** does our rule do better by offering a lower price and waiting, with no fee?
**Answer:** no. All 8 versions lost money in practice, and the best of them failed the exam.

Run on 27 December 2026. Rules and pass mark were written first: see [PLAN.md](PLAN.md).

| Chosen version: 1¢ cheaper, left for 3 days | Profit per dollar |
|---|---|
| Practice (before May 2026) | −3.4% ± 4.0 |
| **Exam (May–October 2026)** | **−3.2% ± 7.0: fail** |
| Exam, generous about fills | −1.3% ± 6.3 |

**Why:** the wrong bets get filled. In the exam, "No" came true in 68% of the bets that were filled and in 78% of those that were not. When "Yes" becomes likelier, "No" gets cheaper and our offer is taken. Waiting longer (14 days) was worse, not better.

**What it means:** keep paying the asking price at the signal, and do not leave old offers standing. The live dummy bot already works that way.

All versions are in `results.txt`.
