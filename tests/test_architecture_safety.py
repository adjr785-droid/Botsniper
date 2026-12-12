"""Static safety regression checks for the staged Botsniper architecture."""
import ast
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "app.py").read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)
FUNCTIONS = {
    node.name: node for node in ast.walk(TREE)
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
}

def source_of(name):
    node = FUNCTIONS[name]
    return ast.get_source_segment(SOURCE, node)

class ArchitectureSafetyTests(unittest.TestCase):
    def test_long_term_storage_is_separate_from_normal_positions(self):
        schema = source_of("_create_long_term_schema")
        for table in ("long_term_coins", "long_term_observations",
                      "long_term_reserve_ledger", "long_term_positions",
                      "long_term_orders", "long_term_cycles", "data_source_health"):
            self.assertIn(table, schema)
        self.assertNotIn("CREATE TABLE IF NOT EXISTS positions", schema)

    def test_long_term_assessment_requires_verified_fresh_sourced_evidence(self):
        fn = source_of("long_term_assessment")
        self.assertIn("verified", fn)
        self.assertIn("source", fn)
        self.assertIn("expires_at", fn)
        self.assertIn("is not None", fn)
        self.assertIn('"INCOMPLETE"', fn)

    def test_verdict_gate_fails_closed_on_missing_or_failed_data(self):
        fn = source_of("verdict_block")
        self.assertIn('"DATA UNAVAILABLE"', fn)
        self.assertIn("except Exception", fn)
        self.assertNotIn("except Exception as e: return None", fn)

    def test_all_automatic_strategy_paths_revalidate_six_stage_gate(self):
        for name in ("open_trade", "_open_new_kind"):
            fn = source_of(name)
            self.assertIn("qualification_gate", fn)
            self.assertIn("final", fn)

    def test_all_automatic_order_routes_use_final_shared_fail_closed_gate(self):
        guard = source_of("automatic_buy_guard")
        for check in ("trading_allowed()", 'STATE.get("live_stop_gate")',
                      "market_is_active_spot_usdt", "health_scores()",
                      "MAX_OPEN_POSITIONS", "qualification_gate",
                      "newtok_gate", "stop_open"):
            self.assertIn(check, guard)
        self.assertIn("automatic_buy_guard(sym, automatic_route)", source_of("place_market_buy"))
        self.assertIn('automatic_route="pullback"', source_of("open_trade"))
        self.assertIn('automatic_route="momentum"', source_of("scan_and_buy_momentum"))
        self.assertIn('automatic_route="strategy"', source_of("_open_new_kind"))
        self.assertIn('automatic_route="auto_dca"', source_of("auto_dca_pass"))
        self.assertIn('automatic_route="new_token" if auto else None', source_of("open_new_token"))
        self.assertNotIn("automatic_route=", source_of("execute_manual_buy"))

    def test_scanner_stages_are_isolated_and_heartbeat_is_persisted(self):
        fn = source_of("_scan_cycle_bg")
        for stage in ("pullback_discovery", "momentum_discovery",
                      "other_strategy_discovery"):
            self.assertIn(stage, fn)
        self.assertIn("for name, fn in stages", fn)
        self.assertIn("except Exception as e", fn)
        self.assertIn("scan_heartbeat", fn)
        self.assertIn("scanner_runs", fn)

    def test_scanner_watchdog_has_stall_alert_and_recovery(self):
        fn = source_of("scanner_watchdog")
        self.assertIn("SCAN_WATCHDOG_SECONDS", fn)
        self.assertIn("SCAN_RESTART_GRACE_SECONDS", fn)
        self.assertIn("os._exit(1)", fn)
        self.assertIn("_scan_cycle_bg", fn)

    def test_long_term_helpers_do_not_submit_orders(self):
        for name in ("long_term_mark_coin", "long_term_record_observation",
                     "long_term_assessment", "long_term_dashboard_text"):
            fn = source_of(name)
            self.assertNotIn("place_market_buy", fn)
            self.assertNotIn("market_sell", fn)


    def test_mode_selector_exposes_both_environments(self):
        self.assertIn('"mode:normal"', source_of("menu_kb"))
        self.assertIn('"mode:longterm"', source_of("menu_kb"))
        self.assertIn("normal_menu_kb", source_of("_handle_callback"))
        self.assertIn("long_term_dashboard_text", source_of("_handle_callback"))

    def test_long_term_dashboard_does_not_mix_normal_wallet(self):
        show_fn = source_of("show")
        self.assertIn('"🌱 LONG TERM"', show_fn)
        dashboard = source_of("long_term_dashboard_text")
        self.assertIn("long_term_reserve_balance", dashboard)
        self.assertIn("long_term_positions", source_of("_create_long_term_schema"))

    def test_automatic_buy_minimum_is_fee_inclusive_and_manual_is_separate(self):
        gateway = source_of("place_market_buy")
        self.assertIn("minimum_gross", gateway)
        self.assertIn("fee-inclusive gross allocation", gateway)
        budget = source_of("default_trade_budget")
        self.assertIn("MIN_TRADE_USDT", budget)
        self.assertIn("minimum_gross=MIN_TRADE_USDT", source_of("open_trade"))
        self.assertIn("minimum_gross=MIN_TRADE_USDT if auto else None", source_of("open_new_token"))


    def test_rotation_executor_is_guarded_idempotent_and_handles_partial_or_uncertain_legs(self):
        executor = source_of("auto_rotation_execute_pass")
        for token in ("READY_REVIEW", "SELL_COMPLETE_BUY_PENDING", "SELLING",
                      "BUY_SUBMITTING", "ORDER_UNCERTAIN", "SELL_PARTIAL",
                      "SELL_UNCONFIRMED", "BUY_UNCERTAIN", "manual", "adopted",
                      '"BGB"', "WATCH", "SELL", "STRONG SELL", "qualification_gate",
                      "qualification_stages", "exit_position", "_rotation_buy_replacement"):
            self.assertIn(token, executor)
        self.assertIn("auto_rotation_execute_pass()", source_of("_watch_dca_loop"))
        self.assertIn('automatic_route="rotation"', source_of("_rotation_buy_replacement"))
        self.assertIn("MIN_TRADE_USDT", source_of("_rotation_buy_replacement"))
        self.assertIn("risk_position_budget", source_of("_rotation_buy_replacement"))
        self.assertIn("ensure_stop", source_of("_rotation_buy_replacement"))
        self.assertIn("BUY_UNCERTAIN", executor)
        self.assertNotIn("automatic_route=", source_of("execute_manual_buy"))

    def test_rotation_replacement_uses_six_stage_strong_buy_and_protected_bot_entry_gate(self):
        fn = source_of("_rotation_buy_replacement")
        self.assertIn('qualification_gate(sym, "rotation-execution")', fn)
        self.assertIn('fresh.get("strong")', fn)
        self.assertIn('automatic_buy_guard(sym, "rotation")', fn)
        self.assertIn("bot_reserve_room", fn)
        self.assertIn("minimum_gross=MIN_TRADE_USDT", fn)

    def test_rotation_review_is_eight_hour_and_does_not_execute_orders(self):
        fn = source_of("auto_rotation_review_pass")
        self.assertIn("8 * 60 * 60", SOURCE)
        self.assertIn('"manual"', fn)
        self.assertIn('"adopted"', fn)
        self.assertIn('"BGB"', fn)
        self.assertIn('row.get("strong")', fn)
        self.assertIn("qualification_stages", fn)
        self.assertNotIn("exit_position(", fn)
        self.assertNotIn("market_sell(", fn)

    def test_five_long_term_criteria_are_separate_from_rsi(self):
        self.assertIn('"buyback_burn"', SOURCE)
        self.assertIn('"volume"', SOURCE)
        self.assertIn('"completed_unlock_cycle"', SOURCE)
        self.assertIn('"utility_adoption"', SOURCE)
        self.assertIn('"development_sustainability"', SOURCE)
        self.assertNotIn("rsi", source_of("long_term_assessment").lower())


    def test_long_term_collectors_use_free_sources_and_require_explicit_mappings(self):
        fn = source_of("long_term_collect_public_data")
        for source in ("api.coingecko.com", "api.llama.fi", "api.github.com", "blockscout.com"):
            self.assertIn(source, fn)
        self.assertIn("coingecko_id", fn)
        self.assertIn("defillama_slug", fn)
        self.assertIn("github_repo", fn)
        self.assertIn("contract_address", fn)
        self.assertIn("symbol does not match", fn)
        self.assertNotIn("long_term_record_observation(", fn)

    def test_long_term_observations_cannot_become_verified_without_url(self):
        fn = source_of("long_term_record_observation")
        self.assertIn("if verified and not", fn)
        self.assertIn("expires_at", source_of("long_term_assessment"))
        self.assertIn("row.get(\"verified\")", source_of("long_term_assessment"))

    def test_long_term_refresh_is_research_only(self):
        fn = source_of("long_term_refresh_all")
        self.assertIn("long_term_collect_public_data", fn)
        self.assertNotIn("place_market_buy", fn)
        self.assertNotIn("market_sell", fn)


    def test_official_disclosure_is_domain_verified_and_quote_checked(self):
        collector = source_of("long_term_collect_public_data")
        self.assertIn("CoinGecko-listed official homepage", collector)
        self.assertIn("redirected outside the verified project domain", collector)
        self.assertIn("OfficialDisclosure", collector)
        ai = source_of("long_term_ai_assess")
        self.assertIn("evidence_quote", ai)
        self.assertIn("quote not in str(value)", ai)
        self.assertIn('"buyback_burn": {"OfficialDisclosure"}', ai)
        self.assertIn('"completed_unlock_cycle": {"OfficialDisclosure"}', ai)

    def test_long_term_ai_scoring_never_submits_orders(self):
        fn = source_of("long_term_ai_assess")
        self.assertIn("buy_ai", fn)
        self.assertNotIn("place_market_buy", fn)
        self.assertNotIn("market_sell", fn)
        self.assertNotIn("exit_position(", fn)

    def test_holdings_summary_uses_aggregate_coin_value_and_free_usdt_once(self):
        fn = source_of("holdings_text")
        self.assertIn("total_live = free_usdt + coin_value", fn)
        self.assertIn("rate = ngn_rate()", fn)
        self.assertIn('f"Coin: {coin_value:,.2f} USDT       Free: {free_usdt:,.2f} USDT"', fn)
        self.assertIn('f"Total Live Balance: {total_live:,.2f} USDT"', fn)
        self.assertIn('f"{coin:<12} {amount:.8g}"', fn)
        self.assertIn('f"             {amount * price:,.2f} USDT"', fn)
        self.assertIn('f"             {verdict}"', fn)
        self.assertNotIn('f"{coin}: {amount * price', fn)

    def test_long_term_dashboard_keeps_execution_explicitly_locked(self):
        dashboard = source_of("long_term_dashboard_text")
        self.assertIn("live execution LOCKED", dashboard)
        self.assertIn("PAPER SIMULATION ONLY", dashboard)
        self.assertIn("long_term_reserve_balance()", dashboard)
        for name in ("long_term_mark_coin", "long_term_record_observation",
                     "long_term_assessment", "long_term_ai_assess",
                     "long_term_collect_public_data", "long_term_refresh_all"):
            fn = source_of(name)
            self.assertNotIn("place_market_buy(", fn)
            self.assertNotIn("market_sell(", fn)
            self.assertNotIn("exit_position(", fn)

    def test_exit_position_retains_nonzero_dust_residual(self):
        fn = source_of("exit_position")
        self.assertIn("if remaining > max(1e-12, old_qty * 1e-8):", fn)
        self.assertIn("DUST RESIDUAL", fn)
        self.assertIn("below the exchange stop/order minimum", fn)
        self.assertIn("update_position(sym, quantity=remaining", fn)
        self.assertIn("if remaining * px >= 1.0:", fn)
        self.assertLess(fn.index("update_position(sym, quantity=remaining"),
                        fn.index("remove_position(sym, why)"))
        self.assertIn("bgb_convert_sold_dust([sym])", fn)

    def test_manage_positions_keeps_positive_sub_dollar_dust_tracked(self):
        fn = source_of("_manage_positions_locked")
        self.assertIn('wallet_qty = float(totals.get(coin, 0) or 0) if totals is not None else None', fn)
        self.assertIn('wallet_qty > 0 and wallet_qty * price < 1.0', fn)
        self.assertIn('continue', fn[fn.index('wallet_qty > 0'):fn.index('if wallet_qty is not None and wallet_qty <= 0:')])
        self.assertLess(fn.index('wallet_qty > 0'), fn.index('closed_stop_fill(p)'))
        self.assertIn('if wallet_qty is not None and wallet_qty <= 0:', fn)
        self.assertIn('DUST HELD', fn)

    def test_live_market_sell_never_estimates_fill_from_wallet_or_ticker(self):
        fn = source_of("market_sell")
        self.assertIn("px, filled, _ = fill_info(o, sym, 0.0)", fn)
        self.assertIn("actual fill price/quantity is unverified", fn)
        self.assertIn("cancel_orders(sym)", fn)
        self.assertNotIn("free_after", fn)
        self.assertNotIn("fetch_ticker", fn)
        self.assertNotIn("Using the estimated price", fn)
        self.assertLess(fn.index("raise RuntimeError"), fn.index("cancel_orders(sym)"))

    def test_rotation_review_is_advisory_not_an_execution_path(self):
        fn = source_of("auto_rotation_review_pass")
        self.assertIn("READY_REVIEW", fn)
        self.assertIn("No order submitted", fn)
        self.assertNotIn("place_market_buy(", fn)
        self.assertNotIn("market_sell(", fn)
        self.assertNotIn("exit_position(", fn)

    def test_thirty_percent_long_term_reserve_is_protected_from_normal_live_buys(self):
        snapshot = source_of("capital_reserve_snapshot")
        self.assertIn("LONG_TERM_RESERVE_PCT = 30.0", SOURCE)
        self.assertIn("funded = long_term_reserve_balance()", snapshot)
        self.assertIn("capital = free + max(0.0, float(exposure)) + funded", snapshot)
        self.assertIn("shortfall = max(0.0, target - funded)", snapshot)
        self.assertIn('"normal_available": max(0.0, free - shortfall)', snapshot)
        dashboard = source_of("long_term_dashboard_text")
        self.assertIn("of total tracked capital", dashboard)
        self.assertIn("Unfunded reserve shortfall:", dashboard)
        buy = source_of("place_market_buy")
        self.assertIn("reserve = capital_reserve_snapshot(bal)", buy)
        self.assertIn('free = float(reserve["normal_available"])', buy)
        self.assertIn("the protected Long Term reserve could not be verified", buy)
        dashboard = source_of("long_term_dashboard_text")
        self.assertIn("Target reserve ({LONG_TERM_RESERVE_PCT:.0f}% of total tracked capital)", dashboard)
        self.assertIn("Ledger-funded reserve:", dashboard)


    def test_long_term_paper_wallet_isolated_from_normal_and_real_wallets(self):
        schema = source_of("_create_long_term_schema")
        self.assertIn("long_term_paper_wallet", schema)
        wallet = source_of("long_term_paper_wallet")
        self.assertIn("LONG_TERM_PAPER_START_USDT", wallet)
        self.assertIn("long_term_positions", wallet)
        self.assertNotIn("fetch_balance", wallet)
        self.assertNotIn("long_term_reserve_ledger", wallet)
        self.assertIn("Virtual wallet is independent", source_of("long_term_dashboard_text"))

    def test_long_term_paper_buy_is_manual_verified_and_order_endpoint_free(self):
        fn = source_of("long_term_paper_buy")
        self.assertIn("long_term_assessment", fn)
        self.assertIn('assessment.get("complete")', fn)
        self.assertIn("BEGIN IMMEDIATE", fn)
        self.assertIn("long_term_paper_wallet", fn)
        self.assertIn("PAPER_FILLED", fn)
        self.assertNotIn("create_market_buy_order", fn)
        self.assertNotIn("create_order(", fn)
        self.assertNotIn("place_market_buy(", fn)
        self.assertIn("already has an open Long-Term paper position", fn)

    def test_long_term_paper_sell_closes_cycle_and_records_net_pnl(self):
        fn = source_of("long_term_paper_sell")
        self.assertIn("BEGIN IMMEDIATE", fn)
        self.assertIn("PAPER_FILLED", fn)
        self.assertIn("net_pnl_usdt", fn)
        self.assertIn("sell_at", fn)
        self.assertNotIn("create_market_sell_order", fn)
        self.assertNotIn("create_order(", fn)
        self.assertNotIn("market_sell(", fn)

    def test_long_term_paper_quote_requires_fresh_public_market_price(self):
        fn = source_of("_long_term_paper_quote")
        self.assertIn("REAL.fetch_ticker", fn)
        self.assertIn("ticker.get(\"timestamp\")", fn)
        self.assertIn("120", fn)
        self.assertNotIn("exchange.create_", fn)

    def test_long_term_paper_controls_are_separate_and_explicit(self):
        callback = source_of("_handle_callback")
        for action in ("lt:buy", "lt:sell", "lt:wallet"):
            self.assertIn(action, callback)
        handler = source_of("handle_command")
        self.assertIn("await_long_term_paper_buy", handler)
        self.assertIn("await_long_term_paper_sell", handler)
        menu = source_of("long_term_menu_kb")
        self.assertIn("Paper Buy", menu)
        self.assertIn("Paper Sell", menu)
        self.assertIn("Paper Wallet", menu)


    def test_long_term_paper_wallet_screen_and_cancel_are_safe(self):
        wallet_text = source_of("long_term_paper_wallet_text")
        self.assertIn('return "\\n".join(lines)', wallet_text)
        callback = source_of("_handle_callback")
        self.assertIn('STATE.pop(pending, None)', callback)
        self.assertIn('"await_long_term_paper_buy"', callback)
        self.assertIn('"await_long_term_paper_sell"', callback)


    def test_long_term_auto_paper_strategy_is_virtual_only(self):
        engine = source_of("long_term_paper_auto_pass")
        self.assertIn("LONG_TERM_PAPER_AUTO_ENABLED", engine)
        self.assertIn("long_term_paper_auto_position", engine)
        self.assertNotIn("create_order(", engine)
        self.assertNotIn("place_market_buy(", engine)
        self.assertNotIn("place_market_sell(", engine)

    def test_long_term_auto_entry_requires_complete_high_score_and_low_zone_recovery(self):
        signal = source_of("_long_term_paper_entry_signal")
        self.assertIn('assessment.get("complete")', signal)
        self.assertIn("LONG_TERM_PAPER_MIN_SCORE", signal)
        self.assertIn("near_low", signal)
        self.assertIn("momentum_turn", signal)
        self.assertIn("25 <= rsi <= 45", signal)
        self.assertIn("LONG_TERM_PAPER_MIN_SCORE", source_of("_long_term_paper_auto_position"))

    def test_long_term_auto_exit_and_reentry_protection(self):
        position = source_of("_long_term_paper_auto_position")
        self.assertIn("LONG_TERM_PAPER_STOP_PCT", position)
        self.assertIn("LONG_TERM_PAPER_TAKE_PROFIT_PCT", position)
        self.assertIn("LONG_TERM_PAPER_TRAIL_PCT", position)
        self.assertIn("LONG_TERM_PAPER_REENTRY_COOLDOWN", position)
        self.assertIn("long_term_paper_sell", position)
        self.assertIn("long_term_paper_buy", position)

    def test_long_term_auto_requires_sufficient_fresh_daily_history(self):
        market = source_of("_long_term_paper_market_snapshot")
        self.assertIn('timeframe="1d"', market)
        self.assertIn("len(valid) < 60", market)
        self.assertIn("now-latest[0] > 36*3600", market)
        self.assertIn("long_term_paper_prices", market)

    def test_long_term_auto_loop_is_started_and_periodic(self):
        loop = source_of("long_term_paper_auto_loop")
        self.assertIn("LONG_TERM_PAPER_AUTO_INTERVAL", loop)
        startup = source_of("run_bot")
        self.assertIn("long_term_paper_auto_thread", startup)


    def test_long_term_open_paper_position_exit_does_not_depend_on_fundamental_or_daily_history(self):
        position = source_of("_long_term_paper_auto_position")
        self.assertIn("if pos:", position)
        self.assertLess(position.index("if pos:"), position.index("assessment=long_term_assessment"))
        self.assertLess(position.index("if pos:"), position.index("snapshot=_long_term_paper_market_snapshot"))
        self.assertIn("_long_term_paper_live_price(symbol)", position)
        self.assertIn("long_term_paper_sell(symbol,reason)", position)

    def test_long_term_live_price_exit_requires_fresh_quote_not_daily_candles(self):
        live = source_of("_long_term_paper_live_price")
        self.assertIn("REAL.fetch_ticker(symbol)", live)
        self.assertIn("now-float(stamp)/1000>120", live)
        self.assertNotIn("fetch_ohlcv", live)

    def test_long_term_auto_signal_uses_fresh_live_ticker_not_only_daily_close(self):
        market = source_of("_long_term_paper_market_snapshot")
        self.assertIn("REAL.fetch_ticker(symbol)", market)
        self.assertIn("now-float(stamp)/1000>120", market)
        self.assertIn('"price":live_price', market)


    def test_holdings_total_live_balance_uses_free_usdt_plus_non_usdt_coins(self):
        holdings = source_of("holdings_text")
        self.assertIn("total_live = free_usdt + coin_value", holdings)
        self.assertIn("rate = ngn_rate()", holdings)
        self.assertNotIn("total_usdt + coin_value", holdings)
        self.assertIn("Coin:", holdings)
        self.assertIn("Free:", holdings)

if __name__ == "__main__":
    unittest.main()


    def test_wallet_ownership_mismatch_blocks_position_market_exit(self):
        fn = source_of("exit_position")
        self.assertIn('exchange.fetch_balance().get("total")', fn)
        self.assertIn("position_balance_consistent(p, totals)", fn)
        self.assertLess(fn.index("position_balance_consistent"), fn.index("market_sell("))
        self.assertIn("No market sell submitted", fn)

    def test_position_reconciliation_never_rewrites_or_deletes_from_aggregate_wallet_balance(self):
        fn = source_of("_reconcile_balances_locked")
        self.assertIn("position_balance_consistent(p, totals)", fn)
        self.assertIn("ownership/balance mismatch", fn)
        self.assertNotIn("update_position(", fn)
        self.assertNotIn("remove_position(", fn)
        self.assertNotIn("cancel_orders(", fn)

    def test_position_manager_pauses_on_unreadable_or_mismatched_wallet_balance(self):
        fn = source_of("_manage_positions_locked")
        self.assertIn("wallet balance is unreadable", fn)
        self.assertIn("position_balance_consistent(p, totals)", fn)
        self.assertIn("Automated market exits are paused", fn)
        self.assertLess(fn.index("position_balance_consistent"), fn.index("_safety_exit(p, sym, price)"))

    def test_position_balance_consistency_uses_finite_values_and_small_tolerance(self):
        fn = source_of("position_balance_consistent")
        for token in ("math.isfinite", "QTY_DRIFT_PCT", "tracked <= 0", "held < 0"):
            self.assertIn(token, fn)


    def test_exchange_stop_replacement_checks_wallet_ownership_before_any_order_write(self):
        fn = source_of("_replace_stop_safely_locked")
        self.assertIn('exchange.fetch_balance().get("total")', fn)
        self.assertIn("QTY_DRIFT_PCT", fn)
        self.assertIn("wallet quantity could not be verified", fn)
        self.assertLess(fn.index("exchange.fetch_balance"), fn.index("place_stop("))
        self.assertLess(fn.index("wallet_qty"), fn.index("place_stop("))
        self.assertIn("existing exchange orders will not be cancelled or resized", fn)


class RotationExecutionSimulationTests(unittest.TestCase):
    """Run the real rotation state-machine functions against isolated SQLite and mocked exchange legs."""

    def setUp(self):
        import sqlite3
        import tempfile
        import threading
        self.tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.tmp.close()
        self.positions = [{"symbol": "OLD/USDT", "quantity": 2.0, "kind": "pullback",
                           "entry_price": 10.0, "stop_loss": 9.0}]
        self.events = []
        self.buy_mode = "ok"
        self.sell_mode = "full"
        self.strong = True
        self.trading = True
        self.ns = {
            "sqlite3": sqlite3, "DB": self.tmp.name,
            "conn": self._connect,
            "EXEC_LOCK": threading.RLock(), "STATE": {}, "STABLES": {"USDT", "USDC", "DAI"},
            "trading_allowed": lambda: self.trading,
            "get_positions": lambda: [dict(p) for p in self.positions],
            "entry_timing": lambda *a, **k: {"price": 8.0, "rsi": 30.0, "ma5": 9.0,
                                               "ma10": 9.5, "change24": -5.0},
            "coin_verdict": lambda *a, **k: ("SELL", "simulated deterioration"),
            "qualification_gate": lambda *a, **k: (True, "ok"),
            "qualification_stages": lambda *a, **k: {"passed": True, "strong": self.strong},
            "exit_position": self._sell,
            "send_alert": lambda msg, **kw: self.events.append(("alert", msg)),
            "log": lambda *a, **kw: None,
            "_rotation_buy_replacement": self._buy,
        }
        tree = ast.parse(SOURCE)
        wanted = {"_rotation_set_status", "auto_rotation_execute_pass"}
        module = ast.Module(body=[n for n in tree.body
                                  if isinstance(n, ast.FunctionDef) and n.name in wanted],
                            type_ignores=[])
        exec(compile(module, "<rotation-simulation>", "exec"), self.ns)
        db = sqlite3.connect(self.tmp.name)
        db.execute("""CREATE TABLE rotation_reviews (
            id INTEGER PRIMARY KEY AUTOINCREMENT, reviewed_at INTEGER NOT NULL,
            held_symbol TEXT NOT NULL, held_verdict TEXT NOT NULL,
            replacement_symbol TEXT NOT NULL, replacement_score REAL,
            status TEXT NOT NULL, reason TEXT NOT NULL)""")
        db.commit()
        db.close()

    def _connect(self, live=False):
        db = self.ns["sqlite3"].connect(self.tmp.name)
        db.row_factory = self.ns["sqlite3"].Row
        return db

    def tearDown(self):
        import os
        try: os.unlink(self.tmp.name)
        except OSError: pass

    def _review(self, status="READY_REVIEW", held="OLD/USDT", replacement="NEW/USDT"):
        db = self.ns["sqlite3"].connect(self.tmp.name)
        cur = db.execute("""INSERT INTO rotation_reviews
            (reviewed_at,held_symbol,held_verdict,replacement_symbol,replacement_score,status,reason)
            VALUES(1,?,?,?,?,?,?)""", (held, "SELL", replacement, 90.0, status, "test"))
        rid = cur.lastrowid
        db.commit()
        db.close()
        return rid

    def _status(self, rid):
        db = self.ns["sqlite3"].connect(self.tmp.name)
        row = db.execute("SELECT status FROM rotation_reviews WHERE id=?", (rid,)).fetchone()
        db.close()
        return row[0]

    def _sell(self, position, price, reason, qty=None):
        self.events.append(("sell", position["symbol"]))
        if self.sell_mode == "full":
            self.positions[:] = [p for p in self.positions if p["symbol"] != position["symbol"]]
        elif self.sell_mode == "partial":
            tracked = next(p for p in self.positions if p["symbol"] == position["symbol"])
            tracked["quantity"] = 1.0

    def _buy(self, symbol):
        self.events.append(("buy", symbol))
        if self.buy_mode == "raise":
            raise RuntimeError("simulated ambiguous buy response")
        self.positions.append({"symbol": symbol, "quantity": 1.0, "kind": "rotation"})

    def test_successful_rotation_runs_sell_then_one_replacement_buy(self):
        rid = self._review()
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "COMPLETED")
        self.assertEqual(self.events[:2], [("sell", "OLD/USDT"), ("buy", "NEW/USDT")])

    def test_incomplete_held_market_data_skips_without_freezing_rotation_queue(self):
        rid = self._review()
        self.ns["entry_timing"] = lambda *a, **k: {"price": None}
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "SKIPPED_INCOMPLETE_DATA")
        self.assertFalse(any(e[0] in ("sell", "buy") for e in self.events))

    def test_recovered_held_coin_skips_rotation_before_any_order(self):
        rid = self._review()
        self.ns["coin_verdict"] = lambda *a, **k: ("BUY", "recovered")
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "SKIPPED_HELD_RECOVERED")
        self.assertFalse(any(e[0] in ("sell", "buy") for e in self.events))

    def test_partial_sell_never_submits_replacement_buy(self):
        self.sell_mode = "partial"
        rid = self._review()
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "SELL_PARTIAL")
        self.assertFalse(any(e[0] == "buy" for e in self.events))

    def test_failed_strong_buy_revalidation_keeps_old_position(self):
        self.strong = False
        rid = self._review()
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "SKIPPED_REPLACEMENT_WEAK")
        self.assertTrue(any(p["symbol"] == "OLD/USDT" for p in self.positions))
        self.assertFalse(any(e[0] == "sell" for e in self.events))

    def test_interrupted_order_is_quarantined_without_retry(self):
        rid = self._review(status="BUY_SUBMITTING")
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "ORDER_UNCERTAIN")
        self.ns["auto_rotation_execute_pass"]()
        self.assertFalse(any(e[0] in ("sell", "buy") for e in self.events))

    def test_uncertain_replacement_buy_is_not_resubmitted(self):
        self.buy_mode = "raise"
        rid = self._review(status="SELL_COMPLETE_BUY_PENDING")
        self.positions.clear()
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "BUY_UNCERTAIN")
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(sum(1 for e in self.events if e[0] == "buy"), 1)

    def test_unresolved_rotation_freezes_other_ready_reviews(self):
        blocked = self._review(status="BUY_UNCERTAIN", held="OLD/USDT", replacement="NEW/USDT")
        ready = self._review(status="READY_REVIEW", held="OLD2/USDT", replacement="NEW2/USDT")
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(blocked), "BUY_UNCERTAIN")
        self.assertEqual(self._status(ready), "READY_REVIEW")
        self.assertFalse(any(e[0] in ("sell", "buy") for e in self.events))

    def test_bgb_and_owner_managed_positions_are_excluded(self):
        rid = self._review(held="BGB/USDT", replacement="NEW/USDT")
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid), "SKIPPED_INVALID")
        rid2 = self._review(held="OLD/USDT", replacement="NEW2/USDT")
        self.positions[0]["kind"] = "manual"
        self.ns["auto_rotation_execute_pass"]()
        self.assertEqual(self._status(rid2), "SKIPPED_NOT_BOT_MANAGED")
        self.assertFalse(any(e[0] in ("sell", "buy") for e in self.events))


class RotationReplacementBuySimulationTests(unittest.TestCase):
    """Exercise the replacement-buy risk/fill/stop path with a fully mocked exchange adapter."""

    def setUp(self):
        import threading
        import math
        self.positions = []
        self.orders = []
        self.alerts = []
        self.stop_ok = True
        self.qualification_ok = True
        self.strong = True
        self.budget = 10.0
        self.gate_routes = []
        class Exchange:
            def fetch_balance(inner):
                return {"free": {"USDT": 100.0}}
        self.ns = {
            "math": math, "EXEC_LOCK": threading.RLock(), "DCA_MIN_STOP_PCT": 2.0,
            "qualification_gate": self._qualification_gate,
            "qualification_stages": lambda *a, **k: {
                "passed": True, "strong": self.strong, "price": 100.0, "stop": 95.0},
            "automatic_buy_guard": lambda sym, route: self.gate_routes.append((sym, route)) or True,
            "exchange": Exchange(), "risk_position_budget": lambda *a: self.budget,
            "equity": lambda: 100.0, "INITIAL_ENTRY_RISK_PCT": 1.0,
            "default_trade_budget": lambda free, budget, reserve: min(free, budget),
            "bot_reserve_room": lambda free: free, "MIN_TRADE_USDT": 5.0,
            "place_market_buy": self._place_buy,
            "fill_info": lambda order, sym, fallback: (100.2, 0.05, 0.001),
            "order_fee_usdt": lambda *a, **k: (0.01, False),
            "add_position": self._add_position,
            "get_positions": lambda: [dict(p) for p in self.positions],
            "ensure_stop": lambda pos: self.stop_ok,
            "PAPER": {"on": False}, "STATE": {},
            "send_alert": lambda msg, **kw: self.alerts.append(msg),
            "_spent": lambda order, spend: spend,
            "TRAIL_PCT": 8.0,
        }
        node = next(n for n in FUNCTIONS.values()
                    if isinstance(n, ast.FunctionDef) and n.name == "_rotation_buy_replacement")
        module = ast.Module(body=[node], type_ignores=[])
        exec(compile(module, "<rotation-buy-simulation>", "exec"), self.ns)

    def _qualification_gate(self, symbol, stage):
        return (self.qualification_ok, "simulated qualification result")

    def _place_buy(self, symbol, spend, **kwargs):
        self.orders.append((symbol, spend, kwargs))
        return {"id": "SIM-BUY-1", "status": "closed"}

    def _add_position(self, symbol, price, qty, stop, **kwargs):
        self.positions.append({"symbol": symbol, "entry_price": price,
                               "quantity": qty, "stop_loss": stop, "kind": kwargs.get("kind")})

    def test_replacement_buy_uses_risk_budget_shared_guard_and_verified_stop(self):
        result = self.ns["_rotation_buy_replacement"]("NEW/USDT")
        self.assertTrue(result)
        self.assertEqual(len(self.orders), 1)
        self.assertEqual(self.orders[0][2]["automatic_route"], "rotation")
        self.assertEqual(self.gate_routes, [("NEW/USDT", "rotation")])
        self.assertEqual(self.positions[0]["kind"], "rotation")
        self.assertAlmostEqual(self.positions[0]["stop_loss"], 95.19, places=2)

    def test_replacement_buy_below_fee_inclusive_minimum_is_blocked(self):
        self.budget = 4.99
        with self.assertRaisesRegex(RuntimeError, "fee-inclusive"):
            self.ns["_rotation_buy_replacement"]("NEW/USDT")
        self.assertEqual(self.orders, [])
        self.assertEqual(self.positions, [])

    def test_unverified_exchange_stop_locks_further_live_automatic_buys(self):
        self.stop_ok = False
        with self.assertRaisesRegex(RuntimeError, "protective exchange stop"):
            self.ns["_rotation_buy_replacement"]("NEW/USDT")
        self.assertTrue(self.ns["STATE"]["live_stop_gate"])
        self.assertEqual(len(self.orders), 1)
        self.assertTrue(any("NOT verified" in msg for msg in self.alerts))

    def test_replacement_qualification_failure_prevents_order_submission(self):
        self.qualification_ok = False
        with self.assertRaisesRegex(RuntimeError, "BUY verdict"):
            self.ns["_rotation_buy_replacement"]("NEW/USDT")
        self.assertEqual(self.orders, [])

    def test_invalid_wide_stop_is_rejected_before_buy(self):
        self.ns["qualification_stages"] = lambda *a, **k: {
            "passed": True, "strong": True, "price": 100.0, "stop": 90.0}
        with self.assertRaisesRegex(RuntimeError, "outside the approved"):
            self.ns["_rotation_buy_replacement"]("NEW/USDT")
        self.assertEqual(self.orders, [])


class ExchangeFillContractTests(unittest.TestCase):
    """Exercise the real fill resolver with mocked CCXT responses; no API calls."""
    def setUp(self):
        import math
        import time
        self.calls = []
        self.ns = {
            "time": time, "math": math,
            "log": lambda *a, **k: None,
            "send_alert": lambda *a, **k: None,
        }
        node = FUNCTIONS["fill_info"]
        module = ast.Module(body=[node], type_ignores=[])
        exec(compile(module, "<fill-contract-test>", "exec"), self.ns)

    def test_uses_exchange_reported_average_and_filled_quantity(self):
        class Exchange:
            def fetch_order(inner, oid, sym):
                return {"id": oid, "average": 101.25, "filled": 0.4,
                        "fee": {"currency": "ABC", "cost": 0.002}}
        self.ns["exchange"] = Exchange()
        self.ns["time"].sleep = lambda *_: None
        result = self.ns["fill_info"]({"id": "O1"}, "ABC/USDT", 1.0)
        self.assertEqual(result, (101.25, 0.4, 0.002))

    def test_aggregates_only_trades_matching_order_id(self):
        class Exchange:
            def fetch_order(inner, oid, sym):
                return {"id": oid, "status": "closed", "average": None, "filled": None}
            def fetch_my_trades(inner, sym, since=None, limit=None):
                return [
                    {"order": "O2", "amount": 0.2, "price": 100, "cost": 20},
                    {"order": "OTHER", "amount": 9, "price": 999, "cost": 8991},
                    {"order": "O2", "amount": 0.3, "price": 102, "cost": 30.6},
                ]
        self.ns["exchange"] = Exchange()
        self.ns["time"].sleep = lambda *_: None
        px, qty, fee = self.ns["fill_info"]({"id": "O2"}, "ABC/USDT", 1.0)
        self.assertAlmostEqual(px, 101.2)
        self.assertAlmostEqual(qty, 0.5)

    def test_unconfirmed_fill_is_rejected_even_when_fallback_quantity_is_supplied(self):
        class Exchange:
            def fetch_order(inner, oid, sym):
                return {"id": oid, "status": "open", "average": None, "filled": 0}
            def fetch_my_trades(inner, sym, since=None, limit=None):
                return []
            def fetch_ticker(inner, sym):
                raise AssertionError("ticker must never be used as a fill estimate")
            def fetch_balance(inner):
                raise AssertionError("wallet balance must never be used as a fill estimate")
        self.ns["exchange"] = Exchange()
        self.ns["time"].sleep = lambda *_: None
        with self.assertRaisesRegex(RuntimeError, "Actual fill price/quantity unavailable"):
            self.ns["fill_info"]({"id": "O3"}, "ABC/USDT", 1.0)

    def test_missing_order_id_cannot_be_reconstructed_from_ticker_or_wallet(self):
        class Exchange:
            def fetch_ticker(inner, sym):
                raise AssertionError("ticker must never be used as a fill estimate")
            def fetch_balance(inner):
                raise AssertionError("wallet balance must never be used as a fill estimate")
        self.ns["exchange"] = Exchange()
        with self.assertRaisesRegex(RuntimeError, "Actual fill price/quantity unavailable"):
            self.ns["fill_info"]({}, "ABC/USDT", 1.0)
