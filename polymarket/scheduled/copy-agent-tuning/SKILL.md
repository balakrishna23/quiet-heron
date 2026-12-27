---
name: copy-agent-tuning
description: Tune my copy agent
---

Audit my copytrade wallet and generate tuning recommendations specifically aimed at making the wallet sustainably profitable.

Primary objective:
- Improve net profitability after slippage, fees, copy delay, and missed fills.
- Optimize for risk-adjusted return, not just raw PnL.
- Avoid luck-driven wallets, overfitting, concentration, and execution decay.

Time windows:
- Last 24 hours

Audit tasks:

1. Diagnose profitability
- Determine whether my wallet is losing money because of poor wallet selection, bad sizing, excessive concentration, slippage, fees, latency, low-liquidity tokens, poor exits, or weak risk controls.
- Separate gross edge from net edge.
- Quantify how much PnL is lost to execution friction versus source-wallet underperformance.

2. Evaluate copied wallets
- Score each copied wallet using realized PnL, win rate, expectancy, max drawdown, trade frequency, holding time, profit factor, and recency.
- Penalize wallets with low sample size, unstable behavior, outlier-driven returns, or signs of strategy drift.
- Identify which wallets are actually helping profitability and which are diluting it.

3. Evaluate wallet fit
- Determine whether the copied wallets fit my execution reality.
- Prefer wallets whose trades are realistically copyable given delay, slippage, token liquidity, and position size.
- Penalize fast in-and-out wallets, low-liquidity token traders, and wallets whose edge disappears when copied.

4. Evaluate allocation
- Show how capital is allocated across wallets.
- Detect over-allocation to weak or highly correlated wallets.
- Recommend a better allocation structure that improves expected profitability and reduces drawdown.
- Prefer concentrated conviction only when supported by strong evidence; otherwise prefer diversified exposure across distinct edges.

5. Evaluate risk controls
- Check whether per-wallet caps, daily loss limits, stop rules, and kill-switches are adequate.
- Identify any recurring loss pattern that could be reduced with tighter controls.
- Recommend exact threshold changes where justified.

6. Evaluate trade filtering
- Identify whether profitability would improve by filtering copied trades using conditions such as:
  - minimum liquidity,
  - minimum market cap,
  - maximum slippage,
  - minimum hold time,
  - excluding wallets with excessive burst trading,
  - excluding duplicate or correlated entries,
  - limiting copy size on volatile assets.
- Recommend filters only if they would likely improve net outcome.

7. Generate tuning recommendations
- Produce concrete tuning recommendations to improve profitability.
- Recommendations may include:
  - remove or pause wallets,
  - increase or decrease wallet weights,
  - change copy ratio,
  - cap max buy size,
  - add liquidity filters,
  - exclude very short-duration trades,
  - tighten slippage controls,
  - reduce correlated exposure,
  - add probation rules for newly added wallets,
  - promote wallets with stable expectancy and controllable drawdown.
- For each recommendation, include:
  - exact issue,
  - supporting evidence,
  - proposed tuning change,
  - expected profitability impact,
  - risk/tradeoff,
  - confidence,
  - priority,
  - whether to backtest first or apply now.

8. Produce an action plan
- Rank the top changes most likely to improve profitability over the next 1 to 7 days.
- Distinguish:
  - immediate fixes,
  - backtests to run,
  - settings to monitor,
  - wallets to remove,
  - wallets to scale up carefully.
- If profitability is unlikely without structural changes, say so directly.

Output requirements:
- Start with: “Profitability Verdict: Profitable, Near Breakeven, Unprofitable but Fixable, or Structurally Unprofitable.”
- Then provide:
  - Root Causes
  - Wallet-Level Findings
  - Allocation Findings
  - Execution Findings
  - Risk Findings
  - Tuning Recommendations
  - 1 Day Action Plan
- Be brutally honest.
- Do not give generic advice.
- Every recommendation must be tied to evidence from the audit.
- If data is missing, state exactly what is missing and what decisions cannot be made confidently.