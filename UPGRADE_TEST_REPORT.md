# Bitget Bot Integrated Upgrade — Test & Audit Record

**Record opened:** 2026-12-12  
**Repository:** adjr785-droid/Botsniper  
**Application file:** `app.py` (single-file application; logical modules will remain in this file)  
**Baseline app blob:** `fa3de614dc92fbfd2909eaf7b1037cd57037bdef`  
**Baseline deployed commit:** `b8aaee2a270ee510e9f2fe9041cbe8f70e2ce47e`  
**Baseline Render deploy:** `dep-dceel995efls738oisp0` — status `live` at audit time.

## 1. Operating and testing rules

- Keep all application code in one Python file, `app.py`, organised into clearly labelled logical modules/sections with shared helpers and one authoritative source for each decision.
- Preserve existing features, Telegram controls, settings, BGB exclusion, wallet safeguards and existing trading behaviour unless an approved upgrade explicitly requires a change.
- Scanner/discovery must run independently of AI, market-regime permissions, bot pause, daily-loss lock and trade execution. A failed trade or AI service must not stop scanning.
- Run continuous automated tests and health checks; retain scan state/heartbeat, retry transient faults with bounded backoff, alert on persistent failures and never treat stale or missing data as current.
- Every observed Bitget/Render/runtime error must be logged, classified, assigned a cause/fix, and retested. Resolved failures become regression tests.
- Use Bitget public and authenticated read-only checks first. No real-money order test is authorised by this record; any live order test requires a separate explicit approval and defined capital limit.
- Do not claim a feature is complete or profitable without test evidence.

## 2. Baseline audit — confirmed findings

### Deployment and runtime
- Latest baseline deployment is live.
- Render event history records an instance termination caused by an out-of-memory kill at the 512 MiB memory limit (2026-12-12 06:31 UTC); a later instance became available.
- Application logs show repeated CoinGecko HTTP 429 rate-limit responses. Existing code retains a cached top-15 exclusion list and postpones refresh on failure.
- Logs also record a Telegram long-poll read timeout.
- Startup logs repeatedly record a missing fallback path `/opt/render/project/src/sniper.db` and duplicate-column migration notices for `tp1_done`, `gross_pnl` and `dca_done`. These need investigation; duplicate-column notices may be idempotent migration attempts and are not yet classified as data loss.
- Render configuration pins Python 3.11.11 and mounts persistent storage at `/var/data`. The service is configured for Paper Mode; live order testing is therefore not currently evidenced.
- The only repository CI workflow found is a `py_compile app.py` syntax check. It is scoped to the `live-execution-10pct` branch and pull requests targeting `main`; no unit, regression, scanner-stall, database, or Bitget API integration suite was found.

### Scanner and resilience
- The scan cycle is recursively rescheduled and uses a separate scan exchange/rate limiter, which is a useful foundation.
- There is no independent scanner watchdog in the supervisor. The supervisor restarts the engine and Telegram listener, but does not independently detect/restart a stalled scan worker.
- Scanning is not fully independent today: momentum screening returns early when `trading_allowed()` is false; the new-strategy scan also returns early when trading is paused; the pullback scan returns early when the current market regime disallows entries. These paths can stop discovery even though execution alone should be blocked.
- The scan cycle runs multiple strategies serially; an uncaught earlier-stage exception can prevent later discovery tasks in that cycle.
- Scanner heartbeat, resumable cursor/state, per-source health and persistent outage reporting need strengthening.

### Entry-gate consistency
- Six-stage qualification (five market stages plus 30-minute Paper Mode) exists and is used by the pullback entry path and momentum execution path.
- Breakout, bounce, verdict and generated-AI strategy orders use `_open_new_kind()`, which checks market regime, trading permission, health and risk sizing but does not call the six-stage qualification gate. This is a confirmed inconsistency to resolve through one fail-closed entry authority.
- The basic `verdict()` path returns a simplified 1H HOLD/SELL result, while six-stage qualification is a separate pipeline. Screens and execution decisions need one consistent verdict source.
- `verdict_block()` catches exceptions and returns `None`; its callers must be audited so missing verdict data cannot accidentally permit an entry.
- Re-entry currently has a bypass in `open_trade(..., rebuy=True)`; this must be reviewed against the approved rule that no automatic entry route bypasses essential safety checks.

### Approved features not yet implemented in this baseline
- Separate fully automated Long-Term mode with its own marked-coin universe, five fundamental potential criteria, reserve, positions, history, entry/exit/re-entry logic and dashboard.
- Automatic 8-hour rotation, limited to bot-managed positions; only rotate when the held coin falls below BUY and a replacement earns STRONG BUY through the full gate. Never rotate BUY-to-BUY. BGB is permanently excluded.
- Separate Normal and Long-Term capital reserves and ledgers; no double allocation. Allocation percentages remain to be configured, so do not assume a split.
- Unified fail-closed six-stage gate for every automatic entry route.
- Continuous scanner supervision independent of strategy execution and AI.
- Continuous test/health framework and durable error-to-regression-test reporting.
- Holdings display: total live spot balance at the very top, immediately above the Holdings heading, without a duplicate lower down.
- Auto-buy sizing must honour the agreed minimum of 5 USDT gross including fees and use the eligible available allocation; manual orders may use Bitget's exchange minimum where allowed. The current code has both `MIN_TRADE_USDT=5.0` and `MIN_ORDER_USDT=1.02`; all execution paths need a trace to verify the effective rule.

## 3. Single-file logical module plan

The implementation will remain in `app.py`, grouped and indexed as:
1. Configuration and constants
2. Exchange clients, routing, rate limits and locking
3. Persistence, database schema and migrations
4. Logging, error ledger and alert delivery
5. Market data, source validation and cache/fallback
6. Continuous scanner, scan workers and scanner watchdog
7. Indicators and shared technical calculations
8. Market regime and authoritative six-stage qualification
9. Normal strategies and candidate scoring
10. Risk, sizing, reserves and portfolio limits
11. Order execution, fills, fees and exchange protective stops
12. Position management, exits and 8-hour rotation
13. Long-Term mode (separate strategy state and capital ledger)
14. Telegram commands, menus, dashboards and output layers
15. Health monitoring, self-healing and service supervision
16. Built-in diagnostics, regression checks and startup validation
17. Main application entry point

This is a logical module layout inside one file, not a move to multiple Python files.

## 4. Test stages and evidence required

| Stage | Test focus | Pass evidence |
|---|---|---|
| A | Static/syntax and import checks | Clean compile/import on deployed Python version |
| B | Database and persistence | Repeatable startup/migration; positions, settings and history survive restart |
| C | Bitget read-only integration | Market list, ticker, candles, order book, balance and open orders validated with source timestamps |
| D | Scanner resilience | Scanner remains active during bot pause, AI outage, regime block, transient API failure and worker restart; heartbeat/cursor recovers |
| E | Strategy/gate regression | Every automatic entry route passes the same fail-closed qualification and risk checks |
| F | Paper execution | Fill, fee, sizing, stop, exit, PnL and reconciliation checks pass |
| G | Long-Term and rotation | Separate ledgers/reserves; 8-hour schedule; BUY-to-BUY and BGB exclusions verified |
| H | Controlled Bitget order test | Only after separate approval, explicit symbol/amount/cap and pre/post balance reconciliation |
| I | Continuous monitoring | Ongoing test results, errors, fixes and retests appended to this report |

## 5. Initial test status

- Source inspection: **completed for baseline audit**.
- Latest Render deployment: **live**.
- Bitget wallet/market read-only activity: **observed in service logs**.
- Bitget live order test: **not performed**.
- Continuous scanner stress/recovery tests: **not yet performed**.
- Automated unit/regression suite: **not yet present**.
- Long-Term mode and automatic rotation: **not implemented in baseline**.
- Profitability: **not established by the available baseline evidence**.

## 6. Change log

| Date | Change / observation | Test result |
|---|---|---|
| 2026-12-12 | Opened integrated-upgrade audit against deployed baseline | Baseline recorded; implementation and Bitget retesting pending |


## 7. Additional source and Bitget evidence (2026-12-12)

- Render application logs show the Bitget ticker universe refreshed with **12,798 symbols** and the live wallet monitor snapshotted **80 non-stable holdings**. This confirms live market/wallet read-only activity, not order execution or trade profitability.
- Holdings currently calculates total live spot balance, but the value is placed in the summary after the USDT line. The requested layout is still pending: total live spot balance must be the first item immediately above the Holdings heading, with no duplicate.
- The shared `default_trade_budget()` can return any amount at or above `MIN_ORDER_USDT=1.02`; it does not enforce the agreed 5 USDT gross minimum on every automatic buy. The first default request is 5 USDT, but risk sizing can reduce it below 5. This requires a route-by-route correction and tests that include fees.
- `gate_check()` and `_new_gate()` use `verdict_block()`; that helper returns `None` on exception, and callers treat `None` as no block. Missing/error verdict data can therefore be interpreted as no verdict restriction. The central gate must fail closed on missing required data.
- The current `open_trade()` applies six-stage qualification to pullback entries but explicitly bypasses it when `rebuy=True`. Momentum entries separately call the six-stage gate. `_open_new_kind()` does not call it, so breakout/bounce/verdict/generated-strategy paths are not consistently gated.
- The current `review_manual_positions()` sends a “ROTATE REVIEW” advisory only; it explicitly places no rotation order. No 8-hour automatic rotation executor or Long-Term code path was found.
- `_verdict_raw()` returns a simplified HOLD/SELL result from 1H data and defaults to HOLD on errors. It is not the same calculation as the six-stage qualification result and must not be used as a substitute for the authoritative entry gate.

## 8. Immediate implementation order

1. Build a safe, independent scanner supervisor and heartbeat; separate discovery from trade permission, AI status, regime blocks and position limits. Isolate each scan stage so one strategy exception does not suppress the remaining discovery stages.
2. Add in-file module boundaries and an index in `app.py`; keep all executable application code in that single file.
3. Add built-in deterministic regression checks and Bitget read-only diagnostics, with test outcomes appended here. Keep order-changing tests disabled.
4. Make one fail-closed qualification/verdict authority serve every automatic entry route, including re-entry; add tests for missing/stale/conflicting data.
5. Correct auto-buy gross minimum/fee handling and verify all order paths against the approved risk/reserve limits.
6. Implement the separate Normal/Long-Term capital ledgers and Long-Term strategy, then the 8-hour rotation executor with BGB and BUY-to-BUY exclusions.
7. Move the live spot balance to the top of Holdings and verify Telegram output/keyboard preservation.
8. Complete staged Bitget read-only and Paper Mode testing. Request separate approval before any real-money order test.



## 2026-12-12 — Holdings display simplification
- Updated `holdings_text()` on the staging branch only.
- Main Holdings overview now places total live spot balance above the Holdings heading and uses a compact per-coin row: coin, 24-hour change, live value, quality and verdict.
- Removed the verbose per-coin RSI, MA5/MA10, 4H technicals, ATH/ATL, source timestamps, entry/stop, quantity and DCA detail from the main Holdings output; the screen points users to individual coin search for detailed technical information.
- Kept live wallet reads read-only, retained USDT/free balance, coin valuation, daily PnL, market sentiment, wallet-monitor freshness, and stock-token warning.
- No trading, sizing, risk, order, reserve or position-management logic was intentionally changed. `main` and the live Render service were not changed or deployed.
- Commit: `94e9436a3b98796df85bb82c998f43bd208c5fb5`.
- Validation status: source update committed; Python compile/runtime and Telegram rendering checks remain pending. No Bitget order test was run.


## 2026-12-12 — Holdings format narrowed to requested three-line layout
- Replaced the compact summary with only the requested per-coin fields: coin and quantity on line one; holding value in USDT on line two; verdict on line three.
- Removed all other Holdings display details, including total wallet balance, USDT/free balance, market sentiment, PnL, quality, 24-hour change, monitoring timestamps, technical indicators, and explanatory notes.
- No trading or wallet-management logic was intentionally changed; live balance remains read-only and verdicts continue to come from the existing `position_advice()` function.
- Staging commit: `67b9fc3c7a9de08c1ee6546b395395594edcb393`.
- Validation and Telegram rendering checks remain pending; no deployment or Bitget order test was performed.


## 2026-12-12 — Scanner resilience upgrade (staging)
- Added a dedicated scanner supervisor, independent of the position/stop-management loop, to schedule scan cycles and monitor worker liveness.
- Added stage-level exception isolation and heartbeat/stage reporting so a failed market refresh or strategy stage does not prevent later scan stages from running.
- Added stale-scanner detection; when a scan is stalled, automatic entries fail closed and the supervisor does not start an overlapping worker that could duplicate orders.
- Pullback, momentum, breakout, bounce, verdict and generated-strategy discovery now continues through trading pauses, position limits, market-regime blocks and AI-plan blocks; those permissions remain enforced at the execution stage.
- Health output now identifies the active scanner stage and reports a stalled scanner.
- Existing position-management loop remains independent; no order sizing, stops, exits, wallet accounting, buttons or manual trade controls were intentionally changed.
- Staging branch: `scanner-resilience-2026-12-12`.
- Source compile, regression, scanner-stall/recovery, Paper Mode and Bitget read-only tests: **pending**. No real-money order test or live deployment of this scanner upgrade was performed.


## 2026-12-12 — Integrated resilience and entry-safety phase (staging)
- Integration branch: `integrated-resilience-gate-2026-12-12`, based on scanner-resilience staging commit `8486c19342121d02e9ef97a447a15f3900508612`.
- Integrated the bounded single-worker Telegram action queue, immediate callback acknowledgement, empty-message suppression and safe display fallback from the Telegram resilience work.
- Made verdict evaluation fail closed when required verdict data is missing or the calculation raises an error; the newer-strategy safety gate now rejects the unavailable-verdict result.
- Applied the six-stage qualification plus 30-minute Paper Mode requirement to breakout, bounce, verdict and generated-strategy entries, pullback re-entries, and automatic new-token entries. Momentum already used the qualification gate.
- Enforced the approved $5.00 gross allocation minimum (including the fee allowance) across automatic-buy sizing paths; manual buy sizing retains the existing Bitget exchange minimum.
- Added deterministic regression tests for fail-closed verdicts, the newer-strategy gate, automatic minimum sizing, qualification checks on new-strategy/re-entry/new-token paths, scanner stage isolation and Telegram latest-pending-action replacement.
- GitHub Actions run `48971808288`: **passed** on Python 3.11; `py_compile app.py` and all 8 regression tests passed.
- These are deterministic mocked/unit checks only. Scanner stall/recovery under real worker conditions, Telegram end-to-end rendering, database/restart tests, Render memory profiling and Bitget authenticated read-only checks remain pending.
- No deployment was triggered; no live order was submitted or modified. The existing $1.75 live position was not accessed or changed.
- Still outstanding: automatic 8-hour rotation, separate Long-Term mode/reserve/ledger, full Paper Mode execution and reconciliation tests, and root-cause profiling of Render memory growth/OOM.


## 2026-12-12 — Bitget reliability hardening (staging)
- Applied a single process-wide request gate across the trading, Telegram and scanner CCXT clients; 429/rate-limit responses increase the shared delay rather than allowing three independent client queues to multiply request pressure.
- Enabled CCXT `adjustForTimeDifference` for Bitget signed-request timestamp handling. This is configuration-level mitigation; authenticated read-only validation and actual clock-drift measurement remain pending.
- Removed the unsupported `fetch_orders()` call from closed stop-history reconciliation. When `fetch_closed_orders()` cannot supply a confirmed trigger fill, the existing disclosed stop-price estimate remains; the dedicated Bitget spot plan-history endpoint still requires a verified response-field mapping before it is used for realized-fill accounting.
- Added a persisted six-hour cooldown after Bitget conversion-limit error 13011, shared by automatic sold-dust conversion and the manual conversion confirmation path.
- Added fail-closed sell validation against market minimum quantity and minimum notional after precision rounding. The bot never rounds a sell quantity upward; if the amount is below exchange limits, no sell order is submitted and the tracked position/stop remain unchanged.
- Added mocked regression coverage for minimum-quantity rejection, persisted six-hour cooldown, and timestamp-adjustment configuration.
- GitHub Actions run `48974391871` on final staged commit `26d528947bf4146aa9dac54003be85f18ea64050`: **passed**. Python 3.11 compilation and all **11** regression tests passed. An earlier intermediate run failed because the cooldown test fixture omitted a constant; the fixture was corrected and the final run passed.
- Shared throttling is process-local and does not coordinate multiple Render instances; deployment remains single-instance until separately verified. Rate-limit recovery timing and endpoint-weight calibration still need observation.
- Bitget trigger-history response mapping, signed-request read-only validation, 429 recovery under load, minimum-notional tests, database/restart persistence and live Render memory profiling remain pending.
- No live exchange API calls, order submissions, cancellations, conversions, deployment or merge were performed. The existing approximately $1.75 live position was not accessed or changed.


### Stop-history follow-up
- Verified the installed CCXT Bitget API surface exposes `fetch_canceled_and_closed_orders()` and documents `params.trigger=True` for spot trigger/plan order history. Updated `closed_stop_fill()` to try this supported unified method first, then retain the existing `fetch_closed_orders()` fallback; the unsupported `fetch_orders()` call remains removed.
- Added a mocked test that verifies the trigger-history method is called with `trigger=True` and that a matching closed sell fill is reconciled.
- GitHub Actions run `48974481988` on test commit `4b521b2601a0f317a54b04279c7f803cb304612e`: **passed**. Python 3.11 compilation and all **12** regression tests passed.
- The test uses a mocked normalized order. A real authenticated Bitget read-only history response and field normalization remain unverified; no live endpoint was called.

## 2026-12-12 — Shared request-gate and sell-minimum follow-up
- Closed the market-initialization bypass: _sync_markets() now loads the shared engine market catalogue through _ENGINE_GATED.load_markets(); the fallback client load also uses the shared _Gated wrapper. Initial market loading therefore participates in the same process-wide request gate as normal exchange calls.
- Added mocked regression tests proving market catalogue initialization uses the shared gate and a sell below Bitget's minimum notional is rejected before any order submission.
- Latest branch commit: ac343ab824b40062d541b5c9c1ae8d058b93d3fa.
- GitHub Actions on that exact commit: integrated regression run 48975560166, scanner validation 48975560231, and live-mode syntax check 48975560141 — all passed. Python 3.11 compilation and all 14 integrated regression tests passed.
- Read-only Render metrics returned samples through 2026-12-12 10:35 UTC; the highest returned memory sample was 536,702,980 bytes at 10:25 UTC (approximately 511.8 MiB), close to the service's 512 MiB limit. The metrics response did not provide newer samples for the requested interval, so this is not a current live-memory measurement or a completed memory profile.
- Render still points to main and the deployed commit remains ab73085190e4d7d1e14a50fc3f44713faba9e34e. PR #6 remains open and draft; no merge, deployment, authenticated Bitget request, order, cancellation or conversion was performed. The existing approximately $1.75 position remains untouched.
- Remaining blockers: profile and reduce memory use under the deployed runtime; verify Bitget authenticated read-only clock adjustment and trigger-history field mapping; test 429 recovery and shared-gate timing under load; verify database/cooldown persistence across restart; and perform end-to-end Telegram/scanner recovery checks.
