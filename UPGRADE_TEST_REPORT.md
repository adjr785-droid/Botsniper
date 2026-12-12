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


## 2026-12-12 — Phase 1 implementation: safety and Long Term foundation
- Added separate Long Term persistence tables for marked coins, five-criterion evidence observations, reserve ledger, positions, orders, trade cycles, data-source health and scanner runs. These tables do not reuse the Normal `positions` table.
- Added Long Term research helpers to mark a candidate, store sourced criterion evidence, calculate a five-criterion score (0–20 per criterion), and render a basic Long Term status summary. Evidence must be verified, sourced, timestamped and have an explicit unexpired `expires_at`; otherwise the assessment remains INCOMPLETE. No Long Term order placement, reserve funding or transfer is enabled in this phase.
- Changed the configured verdict safety check to return `DATA UNAVAILABLE` on missing inputs or exceptions instead of treating an exception as permission to proceed.
- Added final six-stage qualification revalidation to pullback entries and pullback re-entries, and to breakout/bounce/verdict/generated-strategy entries. Added a second qualification check immediately before order submission for those routes.
- Decoupled Normal candidate discovery from trading pause, market-regime permission, daily execution caps and the daily-loss execution lock for pullback, momentum and the newer strategy discovery path; these conditions still block execution.
- Split the background scan cycle into individually guarded stages, added persisted scanner-run records and per-stage heartbeat updates, and added a supervisor watchdog that alerts on a stalled/missing scanner and restarts the process after the configured grace period if a thread remains wedged.
- Added `tests/test_architecture_safety.py` and a staging-only GitHub Actions workflow to compile the app and run static architecture safety checks.
- App commit: `637f51747507c6863311f3451559fbac30dcbbd1`; test commit: `077fb255baba0af47877a7df6de13b05eefa16fb`; workflow commit: `5b80c5e36e7720c7472c6abbdf0ad12674f826ff`.
- Validation status: the GitHub workflow run lookup returned no run for the workflow commit; therefore syntax/tests are NOT yet verified. No Render deploy, live Bitget order, reserve movement or real-money test was performed.
- Remaining implementation: Long Term user interface/mode selector, free-source collectors and multi-source verification, separate reserve funding/reconciliation and execution gates, Long Term entry/exit/re-entry lifecycle, automatic eight-hour rotation, complete all-route execution-gate audit, minimum automatic gross order-size enforcement including fees, full integrated Paper Mode tests, memory/load tests and deployment review.


## 2026-12-12 — Phase 2 implementation: mode UI, dynamic sizing and rotation review
- Added a two-mode first screen with Normal and Long Term choices. Normal opens the existing short-term menu; Long Term opens a separate research dashboard with mark/refresh navigation. The existing Normal menu controls and bottom Telegram keyboard were retained.
- Long Term dashboard is deliberately isolated from the Normal live-wallet banner. Marking a symbol adds it to the research list only; it does not place an order or allocate capital.
- Added an eight-hour rotation eligibility review for bot-managed Normal positions only. Manual/adopted positions and BGB are excluded; held coins must be below BUY and replacement candidates must have a current STRONG qualification after all six stages are revalidated.
- Rotation is review-only at this stage. It records candidates and sends an alert but does not sell or buy; execution remains locked until the complete integrated test suite has passed and the user has reviewed it.
- Changed automatic budget sizing to use the full amount permitted by free balance, risk and reserve caps rather than a fixed first-buy amount. Enforced the $5 minimum as fee-inclusive gross allocation across automatic pullback/re-entry, momentum, breakout/bounce/verdict/generated strategy, automatic DCA and automatic new-token buys; owner-directed manual buys retain the exchange-minimum path.
- Added scanner health status and a stale-data alert when no discovery stage succeeds within the watchdog window.
- App commits in this phase: `e767848fefc5b8f874ec3831879b7d8db3d0537e`, `e5963416e209adada7cd32311ca8bf4184505d27`, `d70065076268a3555dfc83051db7a483e85820c7`, `c0938cdfe4180173a0a61da351da5313317b0c1c`, `49db9fca3e788134fa68a715aa9f737a66ac3fa1`.
- Test updates: `3579559dd1134ed6d000057acb9b6d28cdf1e7cb`, `1a23744a6b27c41aaded715a22322d2cc68ff8f1`, `0a7bd1946d573e970e5d5eff38693f20861cad9d`.
- Draft review PR created for CI only: https://github.com/adjr785-droid/Botsniper/pull/7. It is explicitly marked DRAFT and must not be merged or deployed.
- Validation status: GitHub Actions run lookup and commit status both returned no checks; automated tests and syntax compilation remain unverified. No Render deployment or Bitget order was made.

## Current implementation boundary
Implemented so far: independent Long Term research storage and evidence scoring interface; first-screen mode navigation and research-only dashboard; explicit stale/unverified-data rejection for Long Term scoring; fail-closed configured verdict gate; six-stage final revalidation on core automatic entry/re-entry routes; discovery/execution separation for the covered scanners; scanner stage isolation, run ledger, watchdog and stale-data alert; fee-inclusive $5 minimum for automatic buys; eight-hour rotation eligibility review without order execution.

Still outstanding before production readiness: free-source adapters and source identity mapping (CoinGecko/DefiLlama/GitHub/explorers/official disclosures), automated cross-source verification and evidence scoring, dedicated Long Term reserve funding and wallet reconciliation, Long Term entry/exit/re-entry execution lifecycle, fully integrated Normal/Long Term capital gates, exhaustive audit of every automatic order route including new listings, rotation sell/buy execution and partial-fill recovery, Telegram/command regression tests, Paper Mode end-to-end tests, Render memory/load tests, and verified CI results. Capital split remains unset; no percentage or amount has been assumed.


## 2026-12-12 — Phase 3 implementation: free Long Term data collection
- Extended Long Term coin mapping to accept an explicit CoinGecko ID, DefiLlama protocol slug and GitHub owner/repository, alongside chain and contract address. The Telegram mark flow accepts these as pipe-separated fields; unmapped identifiers are not guessed from ticker symbols.
- Added a raw public-data store with source URL, observation time, expiry and verification marker, plus per-coin/per-source health tracking.
- Added low-frequency and on-demand collectors for Bitget spot price/volume/order book, CoinGecko free public coin data, DefiLlama public protocol TVL/activity metadata, GitHub public repository/latest-commit metadata, and public Blockscout token contract data on supported networks (Ethereum, Optimism, Arbitrum, Base and Polygon).
- Added identity checks: CoinGecko ID symbol must match the marked ticker; when a contract is supplied, its chain/platform address must match; CoinGecko price is cross-checked against Bitget within a broad sanity bound; DefiLlama and Blockscout token symbols/contracts are checked; GitHub repository must be explicitly mapped by the user.
- Raw collection does not create fundamental scores or BUY decisions. Five-criterion scores still require verified, sourced, unexpired evidence with an explicit expiry; the displayed score bands are labelled provisional and are not trading thresholds.
- Added on-demand Long Term source refresh and per-coin source health in the dashboard. Long Term screens do not prepend or expose the Normal wallet balance.
- App commits: `2dcbb1b98ae82be4204c626025be8c263f494e88`, `091838426eecf800bdcb8fd62bea00f436ad25b4`, `24580d65645b34b2077a03fcec1aa6a6f51fe39d`, `17fa738b5a94b979c0da3f9bb7b4d633530f1035`, `23933d41a2c7ac6c78aa57e32aa4fcc6b9407921`.
- Test commit: `2d31531f20ab34339684b77d062f4ba35f5e79f9`.
- Validation remains blocked: GitHub Actions run lookup continues to return no workflow runs or status checks. The new tests and Python compilation have therefore not been executed/verified; no Render deployment or live order has been made.

## Updated remaining work
- Add official-disclosure evidence intake and independent verification/AI analysis for buyback/burn, unlock completion, utility/adoption and sustainability; avoid scoring any criterion from unsupported assumptions.
- Implement the protected Long Term reserve funding, allocation configuration (requires the user's Normal/Long Term split), live balance reconciliation and mode-specific capital gates.
- Implement Long Term entry timing, position sizing, profit exits, thesis-deterioration exits, proceeds return and re-entry lifecycle, initially in Paper Mode.
- Complete rotation execution only after the fail-closed gate and rotation review pass integrated regression tests; include partial-fill/failed-leg recovery and idempotency.
- Audit every remaining automatic order route (including new listings) against the central entry and $5 fee-inclusive gross minimum requirements.
- Run syntax, static regression, unit, Telegram rendering, database migration, Paper Mode end-to-end, source-rate-limit, scanner stall/recovery and Render memory/load tests.
- Resolve CI execution/visibility before any production deployment. Draft PR #7 remains review-only and must not be merged.


## 2026-12-12 — Phase 4 implementation: official disclosures and evidence-constrained AI scoring
- Extended the Long Term mark flow with an optional official disclosure URL. The collector accepts it only over HTTPS and only when its host (including redirects) matches the homepage listed by the exact CoinGecko asset record; it extracts readable HTML/text and stores a one-day source snapshot.
- Added a free public Blockscout contract-data adapter for supported networks (Ethereum, Optimism, Arbitrum, Base and Polygon), validating both contract address and token symbol before accepting the observation.
- Added a Long Term AI scoring pass using the existing AI failover service. The model may score only from fresh, verified source records, must cite an exact source-field reference and an exact quote contained in that field, and is restricted by criterion/source: buyback/burn and completed unlock require OfficialDisclosure; volume uses Bitget/CoinGecko; utility/adoption uses DefiLlama/CoinGecko; development/sustainability uses GitHub/CoinGecko.
- If the official disclosure does not explicitly evidence buyback/burn or completed unlock, those criteria remain incomplete; the model is instructed not to infer them from supply movements or unrelated signals. RSI is explicitly excluded from fundamental scoring.
- Long Term scoring remains research-only. The proposed score bands are displayed as PROVISIONAL, and no score triggers an order. The dashboard and mark/refresh flow remain separated from Normal wallet balance and capital.
- App commits: `60df4729e925e32db8d2d54b57ee84714a67bac0`, `211be2abde1333d082350f3385d51248449366b3`.
- Test commit: `106c482c652bbcbe3ade65cb5a396eca00994a11`.
- Validation status unchanged: GitHub Actions and commit-status lookups return no checks; compilation and tests remain unverified. No production deployment or live Bitget order has been made.

## Updated staging snapshot
- Staging branch: `upgrade-stage-2026-12-12`.
- Current `app.py` blob SHA: `087fa30a8f9f733e99e8425fd90f36e6ae030bbd` (approximately 9,407 lines).
- Current test file: `tests/test_architecture_safety.py`; staging workflow: `.github/workflows/staging-architecture.yml`.
- Draft PR #7 remains open for validation only; it is not approved for merge or deployment.


## Latest staging revision
- Latest app.py content SHA: `625c53222e7ca29639e0d11a9e6ab5412e05fe49`; line count: 9410.
- Latest app commit after Phase 4: `b840d6dedafa45adf3a14d5cdc51a0f68bd77c19` (re-run Long Term AI assessment when a coin's source mappings are edited).
- Latest test file SHA: `832027c939cb01e78e8bf75608bc541fb49f2da8`.
- No workflow run/status check is visible for the current staging head; do not treat the code as syntax-tested or regression-tested.


## 2026-12-12 — Phase 5: Holdings layout regression coverage
- Reviewed the current staging `holdings_text()` implementation against the user's corrected format: one aggregate `Coin` value and one free-USDT figure in the summary; individual assets appear only in the lower three-line detail block (symbol/quantity, USDT value, verdict).
- Confirmed total live balance is calculated as total USDT wallet balance plus the summed USDT value of eligible coin holdings; the summary does not repeat each asset.
- Added static regression tests for this exact Holdings layout, for the Long-Term dashboard's explicit execution lock, and for rotation remaining advisory-only.
- Test update commit: `cb6cba07188bde4f7cbfff52b9dbc7db80008e9a`.
- GitHub Actions run `48990065382` was queued at the time of this report update; results are pending. No production deployment or Bitget order was made.


## 2026-12-12 — Phase 5 validation result
- GitHub Actions run: `48990065382` — **completed successfully** on Python 3.11.18.
- `python -m py_compile app.py`: **passed**.
- `python -m unittest discover -s tests -v`: **20 tests passed** in 1.967 seconds, including the new Holdings layout, Long-Term execution-lock and rotation advisory-only checks.
- This validates syntax and static architecture assertions only. It does not validate database migrations against the live Render disk, Telegram rendering, API rate-limit recovery, scanner stress/recovery, Paper Mode order/fill/stop handling, or live exchange execution.
- No Render deployment, real-money order, reserve transfer, or rotation order was performed.


## 2026-12-12 — Phase 6: 30% Long-Term reserve protection
- User selected **30%** for the Long-Term allocation.
- Added `LONG_TERM_RESERVE_PCT = 30.0` and a fail-closed capital snapshot. The target is 30% of current free USDT plus verified Normal bot-tracked exposure; this keeps the target from shrinking merely because Normal converts free USDT into tracked positions.
- Normal live buys now subtract the protected Long-Term target from free USDT before applying the existing Normal live-exposure cap. If the balance or tracked exposure cannot be verified, the buy is blocked.
- Long-Term dashboard displays the target reserve and the separately ledger-funded reserve. **No funds have been transferred or credited to the ledger**, and Long-Term order execution remains locked; this is a protected allocation calculation, not an exchange sub-account.
- Validation: GitHub Actions run `48990372850` passed Python compilation and **21 architecture safety tests**.
- This does not yet validate live wallet reconciliation, paper order lifecycle, or actual reserve funding. No Render deployment or live order was made.


## 2026-12-12 — Phase 7: Reserve reconciliation correction
- Corrected the reserve model to include any already ledger-funded Long-Term balance in total tracked capital, then subtract only the **unfunded shortfall** from Normal free USDT. This avoids double-withholding once reserve funding is later implemented.
- Corrected dashboard wording: the 30% target is based on total tracked capital (free wallet USDT + verified Normal tracked exposure + ledger-funded Long-Term reserve), not free USDT alone.
- Regression test was updated to cover funded-reserve reconciliation and the revised dashboard label.
- An earlier CI run for this change failed because the test still asserted the old calculation/label; that stale assertion has been corrected in commit `4a22b74369969144d1239ac313e7512241bd5d63`. The corrected test run has not yet been observed as complete.
- No deployment, reserve transfer or trade was made.


## 2026-12-12 — Phase 7 validation result
- Corrected validation run `48990650096` completed successfully: Python compilation passed and **21 architecture safety tests passed**.
- The earlier failed run `48990609785` was caused by stale test expectations after the reserve calculation was corrected; the updated tests now pass.


## 2026-12-12 — Phase 8: Isolated Long-Term paper wallet and manual simulation cycle
- Added a dedicated persistent `long_term_paper_wallet` table and virtual starting balance (default 100 USDT, configurable with `LONG_TERM_PAPER_START_USDT`). It is independent of Normal Mode's PaperEx wallet, the exchange wallet, and the protected 30% reserve; no real funds are transferred or credited.
- Added explicit Telegram actions for Paper Buy, Paper Sell and Paper Wallet. Paper buy requires a marked coin, no existing open Long-Term position, all five criteria with fresh verified sourced evidence, a fresh public ticker, and sufficient virtual cash. It uses ask-side pricing plus configured slippage and simulated fees.
- Paper sell closes the full simulated position using a fresh public bid, records fees and net realised PnL, closes the cycle, and returns proceeds to the virtual wallet. Buys/sells are atomic database transactions and have concurrency protection.
- Paper orders are stored as `PAPER_FILLED` in the Long-Term-only order/cycle tables. The paper functions use public ticker reads only; they do not call exchange order endpoints. BGB and stablecoins are excluded from Long-Term paper buys.
- Dashboard now distinguishes the 30% protected reserve from virtual paper cash and explicitly states: paper simulation only; live execution remains locked.
- This is a **manual simulation plumbing stage**, not yet the automated Long-Term entry/exit/re-entry strategy. It does not yet implement market timing, scale-in, target/trailing exits, automatic re-entry, or live reserve funding.
- Validation: run `48991670835` completed successfully; Python compilation passed and **27 architecture safety tests passed**. An earlier run `48991535191` failed because it ran against the test file before its updated dashboard assertion was committed; the subsequent full run passed.
- No Render deployment, live order, real-fund transfer or reserve funding was performed.


## 2026-12-12 — Phase 9: Automated Long-Term Paper entry, exit and re-entry
- Added a periodic Long-Term paper strategy worker (30-minute default; configurable) that evaluates only coins explicitly marked in Long-Term. It uses its separate virtual wallet and Long-Term-only paper position/order/cycle records.
- Entry requires all five fundamental criteria to be complete and fresh, a configurable provisional score threshold (default 80/100), at least 60 valid daily candles, a fresh ticker, price within 12% of the 30-day low, RSI between 25 and 45, and a recovery confirmation (live price above previous daily close and MA5 at/above MA20). The threshold and signal are experimental simulation parameters, not a validated profitable strategy or an approved live-trading rule.
- Each simulated entry uses at most 20% of current virtual free cash (configurable, capped at 50%) and respects the paper order minimum. Buys include simulated fee and configured slippage.
- Existing paper positions are checked for exits independently of the fundamental score result, so missing fundamental data does not suppress price-based paper protection. Exits simulate a hard stop at -12%, take profit at +15%, or trailing protection after price rises above entry and falls 8% from the recorded peak. Each is configurable.
- After a paper sale, re-entry is allowed only after a 24-hour cooldown (configurable) and only if the full fresh entry signal qualifies again. No automatic buy is forced simply because virtual cash is available.
- Price history is stored separately from normal trading data. Stale/missing daily candles or ticker data block automated actions. Paper execution calls no live exchange order endpoint.
- A review of the first CI attempt found a test referencing a non-existent startup function; the test was corrected to inspect the actual `run_bot` startup. Validation run `48992192027` completed the compile and test steps successfully: **34 tests passed**.
- These are architecture/source regression tests; they do not constitute a live exchange integration test, profitability backtest, or proof of simulated fill accuracy. The strategy remains experimental Paper Mode only; live Long-Term execution is locked.
- No Render deployment, real order, real-fund transfer or reserve funding was performed.


## 2026-12-12 — Phase 10: Independent Long-Term paper position protection
- Corrected an important lifecycle issue: an already-open Long-Term paper position is now managed from a fresh Bitget ticker independently of the five fundamental scores and the 60-day candle-history requirement. Missing fundamental evidence or incomplete daily history therefore does not, by itself, suppress the paper stop-loss, take-profit or trailing-protection check.
- The exit path still fails closed if the spot market is not confirmed active or the live ticker is missing, invalid, future-dated or older than 120 seconds. The actual simulated sale independently obtains a fresh bid quote.
- New entries still require complete five-criterion evidence and the full daily-history/technical entry conditions; this change does not relax entry approval.
- CI run `48992737988` (run #54) passed Python compilation and **35 architecture safety tests**. The run was triggered by the test commit after the source update, so it includes the revised exit tests and source.
- No Render deployment, live exchange order, real-fund transfer or reserve funding was performed.


## 2026-12-12 — Phase 11: Holdings live-balance calculation
- Corrected the Holdings summary calculation so **Total Live Balance = free USDT + the aggregate USDT value of all non-USDT spot holdings**. Locked USDT is not counted as free/deployable balance; the separate `Free` line continues to show free USDT, and the aggregate `Coin` line is shown once rather than repeating every coin in the summary.
- Holdings now calls the existing `ngn_rate()` helper for the exchange-rate display rather than reading a potentially stale cache value directly. The existing per-coin quantity, USDT value and verdict rows are preserved.
- An initial test run exposed an outdated assertion expecting total USDT (including locked funds); the assertion was corrected to match the user's specified free-USDT definition. Final CI run `48992971718` (run #59) passed Python compilation and **36 architecture safety tests**.
- This does not change trading decisions, balances, orders or exchange funds. No Render deployment or live order was performed.


## 2026-12-12 — Phase 12: shared final automatic-buy safety gate
- Added one final fail-closed gate at the single buy gateway for every bot-initiated buy route: pullback/re-buy, momentum, breakout/bounce/verdict/generated strategies, automatic DCA and automatic new-token entries. Owner-directed manual buys do not opt into this gate and retain their separate manual checks.
- The shared gate rechecks trading lock state, the verified-stop emergency lock, active Bitget spot market, bot health, duplicate/maximum-position limits and the applicable route-specific qualification. Six-stage routes revalidate their BUY verdict at the gateway; new-token entries rerun listing wait/volume/spread/run-up/daily-limit checks against a fresh ticker; automatic DCA rechecks the existing position, one-DCA limit and verified exchange stop.
- Existing strategy filters, risk sizing, reserve protection, $5 fee-inclusive automatic minimum and manual-buy rules remain in place. No order was submitted and no Render deployment was made.
- Added a static regression test covering all automatic order routes and confirming manual execution does not opt into the automatic gate. CI validation is pending.


## 2026-12-12 — Phase 13: staged automatic rotation executor
- Added a separate executor that processes only reviewed bot-managed positions. Immediately before selling, it rechecks that the held coin is WATCH/SELL/STRONG SELL, the replacement still passes all six stages and is STRONG BUY, the replacement is not already held, and trading/stop safety locks permit action. BGB, stablecoins, manual positions and adopted positions are excluded.
- Rotation runs one reviewed pair at a time. It closes the old position through the existing protected sell/position-accounting path; a partial or unconfirmed sell prevents the replacement buy. The replacement uses the shared automatic-buy gate, normal risk sizing, reserve/exposure limits, fee-inclusive $5 minimum, and verified exchange-stop installation.
- Persistent review states track each order leg. In-flight or ambiguous sell/buy states are quarantined after restart and are never blindly resubmitted; a failed replacement leg leaves proceeds in USDT and raises an alert for reconciliation. The executor is called by the existing 60-second supervisor after the eight-hour review check.
- Added static regression checks for the rotation state machine, exclusions, revalidation, partial/uncertain outcomes and protected replacement buy. This is staged code only; no live order or Render deployment was made. CI validation pending.


## 2026-12-12 — Phase 14: isolated rotation execution simulations
- Added six executable tests that run the actual rotation state-machine functions against temporary SQLite storage and mocked sell/buy legs; no exchange client, API credentials or live order endpoints are involved.
- Scenarios cover successful sell-then-buy sequencing, partial sell blocking the replacement, failed STRONG BUY revalidation preserving the old position, interrupted in-flight order quarantine, uncertain replacement buy not being resubmitted, and BGB/manual-position exclusions.
- CI run `48994375383` (run #72) passed Python 3.11 compilation and **45 tests** (39 architecture tests plus 6 isolated rotation execution simulations).
- These simulations validate the state-machine decisions and database transitions only. They do not yet test actual Bitget order payloads, partial-fill reconciliation, fee/precision behavior, stop placement, or long-running recovery. No Render deployment and no live orders were made.


## 2026-12-12 — Phase 15: replacement-buy execution simulations
- Added five isolated simulations for the real replacement-buy helper: risk-budget sizing and shared rotation gate, fee-inclusive minimum enforcement, failed six-stage qualification, invalid stop-distance rejection, and the emergency lock/alert when a filled replacement cannot obtain a verified exchange stop.
- CI run `48994489610` (run #74) passed Python 3.11 compilation and **50 tests** (39 architecture checks plus 11 isolated rotation sell/buy simulations).
- These are mocked adapter tests; Bitget order payload/precision, real fill reconciliation, live protective-stop verification and extended runtime recovery still require a dedicated sandbox/testnet validation before production. No Render deployment or live order was made.


## 2026-12-12 — Phase 16: fail-closed exchange fill reconciliation
- Removed the unsafe buy-fill fallback that estimated execution price from the current ticker and quantity from the wallet balance when Bitget had not confirmed the order fill. Wallet balances can include pre-existing holdings and ticker prices are not execution prices; using them could misstate position size, entry price, fees, PnL and protective-stop quantity.
- Fill accounting now accepts only the submitted order's reported fill, a follow-up exchange order lookup, or matched private trade records for that exact order ID. If these sources do not confirm a positive filled quantity and price, the operation raises an explicit unconfirmed-fill error for reconciliation; it does not invent a fill.
- Added four mocked CCXT contract tests for order-reported fills, matching trade aggregation, rejection of unconfirmed fills even when a fallback quantity is supplied, and rejection when no order ID is available.
- CI run #77 passed Python 3.11 compilation and **54 tests** (50 previous architecture/rotation tests plus 4 exchange-fill contract tests). These are mocked exchange responses, not Bitget Demo execution.
- Bitget Demo API credentials have not been supplied to the deployment environment, so actual Demo order payload/precision, fill reconciliation, protective-stop placement and restart recovery remain unverified. No real funds, live orders or production deployment were used.
