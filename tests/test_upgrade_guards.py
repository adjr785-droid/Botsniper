import ast
import math
import queue
import threading
import time
import types
import unittest
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "app.py"
SOURCE = APP.read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)

def load_function(name, namespace):
    node = next(n for n in TREE.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name)
    module = ast.Module(body=[node], type_ignores=[])
    exec(compile(module, str(APP), "exec"), namespace)
    return namespace[name]

class EntrySafetyTests(unittest.TestCase):
    def test_verdict_data_error_fails_closed(self):
        ns = {
            "VERDICT_BLOCK": True,
            "entry_timing": lambda *a, **k: (_ for _ in ()).throw(RuntimeError("feed down")),
            "log": lambda *_: None,
        }
        self.assertEqual(load_function("verdict_block", ns)("ABC/USDT"), "VERDICT DATA UNAVAILABLE")

    def test_new_strategy_gate_blocks_unavailable_verdict(self):
        ns = {
            "is_untradable": lambda s: False,
            "top_token_set": lambda: {"ABC"},
            "MIN_VOLUME_USDT": 500_000,
            "GATE_MAX_SPREAD_PCT": 0.5,
            "cooldown_left": lambda s: 0,
            "verdict_block": lambda *a: "VERDICT DATA UNAVAILABLE",
        }
        ticker = {"quoteVolume": 900_000, "bid": 1.0, "ask": 1.001}
        self.assertFalse(load_function("_new_gate", ns)("ABC/USDT", ticker))

    def test_default_budget_enforces_caller_minimum(self):
        ns = {
            "MIN_ORDER_USDT": 1.02,
            "math": math,
            "kv_get": lambda *a: 1,
            "_trade_allocation_key": lambda: "buys",
            "log": lambda *_: None,
        }
        budget = load_function("default_trade_budget", ns)
        self.assertEqual(budget(4.99, 10, 10, 5.0), 0.0)
        self.assertEqual(budget(5.00, 10, 10, 5.0), 5.0)
        self.assertEqual(budget(1.75, 10, 10, 1.02), 1.75)

    def test_new_strategy_entry_requires_six_stage_pass(self):
        notes = []
        ns = {
            "qualification_gate": lambda *a: (False, "Paper Mode still running"),
            "_scan_note": lambda *a: notes.append(a),
        }
        fn = load_function("_open_new_kind", ns)
        self.assertFalse(fn("ABC/USDT", 1.0, 0.94, 1.12, 2.0, "breakout", "k", 0, "BUY", "test"))
        self.assertTrue(notes)

    def test_rebuy_cannot_bypass_six_stage_gate(self):
        notes = []
        ns = {
            "exchange": types.SimpleNamespace(fetch_ohlcv=lambda *a, **k: []),
            "qualification_gate": lambda *a: (False, "six-stage test pending"),
            "_scan_note": lambda *a: notes.append(a),
        }
        self.assertFalse(load_function("open_trade", ns)("ABC/USDT", 1, 50, "test", rebuy=True))
        self.assertTrue(notes)

    def test_automatic_new_token_requires_six_stage_pass(self):
        ns = {
            "qualification_gate": lambda *a: (False, "six-stage test pending"),
        }
        fn = load_function("open_new_token", ns)
        with self.assertRaisesRegex(ValueError, "six-stage qualification"):
            fn("ABC/USDT", 5.0, auto=True)

class TelegramQueueTests(unittest.TestCase):
    def test_newest_pending_action_replaces_older_queued_action(self):
        pending = queue.Queue(maxsize=1)
        pending.put((lambda: None, ()))
        class AliveWorker:
            def is_alive(self):
                return True
        ns = {
            "queue": queue,
            "threading": threading,
            "_TG_TASK_QUEUE": pending,
            "_TG_TASK_LOCK": threading.Lock(),
            "_TG_TASK_THREAD": AliveWorker(),
            "log": lambda *_: None,
        }
        latest = lambda value: value
        self.assertTrue(load_function("_queue_tg_task", ns)(latest, "latest"))
        fn, args = pending.get_nowait()
        self.assertIs(fn, latest)
        self.assertEqual(args, ("latest",))
        pending.task_done()

class ScannerIsolationTests(unittest.TestCase):
    def test_one_failed_stage_does_not_skip_later_stages(self):
        calls = []
        state = {
            "scan_heartbeat": 0, "scan_stage": "idle", "scan_regime_error": False,
            "scan_cycle_errors": [], "scan_running": True, "scan_finished": 0,
            "scan_next_at": 0, "scan_stale": False,
        }
        ns = {
            "STATE": state,
            "_L": types.SimpleNamespace(ctx=None),
            "time": types.SimpleNamespace(time=lambda: 1000.0),
            "log": lambda *_: None,
            "note_error": lambda *_: None,
            "_swallow": lambda *_: None,
            "btc_ok": lambda: calls.append("btc"),
            "update_market_regime": lambda: calls.append("regime"),
            "scan_and_buy": lambda: (_ for _ in ()).throw(RuntimeError("pullback failed")),
            "momentum_scan": lambda: calls.append("momentum_discovery"),
            "scan_and_buy_momentum": lambda: calls.append("momentum_entry"),
            "scan_new_strategies": lambda: calls.append("new_strategies"),
            "SCAN_SECONDS": 60,
        }
        load_function("_scan_stage", ns)
        load_function("_scan_cycle_bg", ns)()
        self.assertEqual(calls, ["btc", "regime", "momentum_discovery", "momentum_entry", "new_strategies"])
        self.assertFalse(state["scan_running"])
        self.assertEqual(state["scan_stage"], "idle")

if __name__ == "__main__":
    unittest.main()


class ExchangeReliabilityTests(unittest.TestCase):
    def test_sell_quantity_below_exchange_minimum_fails_before_order(self):
        calls = []
        ex = types.SimpleNamespace(
            fetch_balance=lambda: {"free": {"ABC": 10}},
            amount_to_precision=lambda s, q: str(q),
            market=lambda s: {"limits": {"amount": {"min": 1.0}, "cost": {"min": None}}},
            create_market_sell_order=lambda *a: calls.append(a),
        )
        ns = {
            "EXEC_LOCK": threading.RLock(), "exchange": ex,
            "time": types.SimpleNamespace(sleep=lambda *_: None),
        }
        with self.assertRaisesRegex(RuntimeError, "below Bitget minimum"):
            load_function("market_sell", ns)("ABC/USDT", 0.5)
        self.assertEqual(calls, [])

    def test_sell_below_exchange_minimum_notional_fails_before_order(self):
        calls = []
        ex = types.SimpleNamespace(
            fetch_balance=lambda: {"free": {"ABC": 10}},
            amount_to_precision=lambda s, q: str(q),
            market=lambda s: {"limits": {"amount": {"min": 0.1}, "cost": {"min": 5.0}}},
            fetch_ticker=lambda s: {"bid": 1.0, "last": 1.0},
            create_market_sell_order=lambda *a: calls.append(a),
        )
        ns = {
            "EXEC_LOCK": threading.RLock(), "exchange": ex,
            "time": types.SimpleNamespace(sleep=lambda *_: None),
        }
        with self.assertRaisesRegex(RuntimeError, "below exchange minimum"):
            load_function("market_sell", ns)("ABC/USDT", 2.0)
        self.assertEqual(calls, [])

    def test_market_catalogue_initialization_uses_shared_gate(self):
        loaded = []
        class Target:
            markets = None
            def set_markets(self, markets): self.markets = {m["symbol"]: m for m in markets}
        engine = types.SimpleNamespace(markets={})
        def gated_load():
            loaded.append(True)
            engine.markets = {"ABC/USDT": {"symbol": "ABC/USDT"}}
        ns = {
            "_ENGINE_EX": engine,
            "_ENGINE_GATED": types.SimpleNamespace(load_markets=gated_load),
            "_Gated": lambda ex: types.SimpleNamespace(load_markets=lambda: loaded.append("fallback")),
            "_MARKET_SYNC_LOCK": threading.Lock(),
            "log": lambda *_: None,
        }
        target = Target()
        load_function("_sync_markets", ns)(target)
        self.assertEqual(loaded, [True])
        self.assertIn("ABC/USDT", target.markets)

    def test_six_hour_conversion_cooldown_is_persisted(self):
        stored = {}
        now = [1000.0]
        ns = {
            "BGB_CONVERT_COOLDOWN_SECONDS": 21600,
            "time": types.SimpleNamespace(time=lambda: now[0]),
            "kv_get": lambda k, default=0: stored.get(k, default),
            "kv_set": lambda k, v: stored.__setitem__(k, v),
            "log": lambda *_: None,
        }
        mark = load_function("_bgb_mark_conversion_cooldown", ns)
        left = load_function("_bgb_conversion_cooldown_left", ns)
        self.assertTrue(mark("Bitget 13011 Can be convert 1 times every 6 hours"))
        self.assertEqual(left(), 21600.0)
        now[0] += 60
        self.assertEqual(left(), 21540.0)
        self.assertFalse(mark("generic API error"))

    def test_timestamp_adjustment_is_enabled_in_exchange_options(self):
        self.assertIn("'adjustForTimeDifference': True", SOURCE)
        self.assertIn("_ENGINE_GATED, _UI_GATED, _SCAN_GATED", SOURCE)


    def test_stop_history_uses_supported_trigger_history_method(self):
        calls = []
        class Exchange:
            def fetch_canceled_and_closed_orders(self, *args, **kwargs):
                calls.append((args, kwargs))
                return [{
                    "side": "sell", "status": "closed", "filled": 2.0,
                    "average": 0.9, "price": 0.9, "info": {},
                }]
            def fetch_closed_orders(self, *args, **kwargs):
                raise AssertionError("fallback should not run after supported method returns rows")
        ns = {
            "exchange": Exchange(),
            "_stop_price": lambda order: 1.0,
            "_stop_cmp_price": lambda symbol, price: 1.0,
            "order_fee_usdt": lambda *a, **k: (0.01, False),
            "_estimated_fee": lambda *a: 0.02,
            "log": lambda *_: None,
        }
        result = load_function("closed_stop_fill", ns)({
            "symbol": "ABC/USDT", "opened_at": 100, "stop_loss": 1.0, "quantity": 2.0,
        })
        self.assertEqual(result, (0.9, 2.0, 0.01, True, False))
        self.assertTrue(calls[0][1]["params"]["trigger"])
