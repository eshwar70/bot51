"""Offline broker simulations for the 6dad60e pre-live audit."""

import base64
import copy
import io
import json
import os
import tempfile
import threading
import unittest
import urllib.error
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

from adaptive import effective_profile
from core import IST, Blocked
from fast_practice import QuickPracticeEngine, load_fast_config
from live_broker import (
    BrokerHTTPError,
    LiveUpstoxBroker,
    OrderLimiter,
    PendingExecution,
    RateLimited,
    ReconciliationError,
    Response,
    UpstoxHTTP,
)
from streaming import UpstoxStreams
from test_adaptive import HERE, NOW, config, snapshot
from test_execution import ExchangeDouble
from winner_51_bot import _run_session


class Clock(datetime):
    current = NOW

    @classmethod
    def now(cls, tz=None):
        return cls.current.astimezone(tz or IST)


class BrokerScenarios(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        env = patch.dict(os.environ, XDG_STATE_HOME=tmp.name)
        env.start()
        self.addCleanup(env.stop)
        self.c = config()
        self.api = ExchangeDouble()
        self.api.bid, self.api.ask = 24.95, 25.0
        for module in ("live_broker", "fast_practice", "winner_51_bot"):
            p = patch(module + ".datetime", Clock)
            p.start()
            self.addCleanup(p.stop)
        self.at(NOW)
        self.b = LiveUpstoxBroker(self.c, self.folder, transport=self.api)
        self.b.start()
        self.addCleanup(self.b.close)
        self.e = QuickPracticeEngine(self.c, self.folder, self.b)
        self.e.s["day"] = NOW.date().isoformat()
        self.o = snapshot()["options"][0]
        self.o.update(bid=self.api.bid, ask=self.api.ask)
        self.ctx = dict(
            time=NOW.isoformat(),
            signal_created=NOW.isoformat(),
            entry_end_clock="14:00",
            contract=self.o,
            vix=16.0,
            setup="1M_MOMENTUM",
            regime="normal",
            buy_ceiling=25.1,
            stop_fraction=0.10,
            target_fraction=0.32,
            max_hold_minutes=55,
        )

    def at(self, when):
        Clock.current = when
        self.api.timestamp = when.isoformat()

    def posts(self, side):
        return [
            body
            for method, path, _, body in self.api.requests
            if method == "POST" and path == "/v3/order/place" and body["transaction_type"] == side
        ]

    def buy(self, qty=130):
        return self.e._execute_live("BUY", self.o, qty, self.ctx)

    def test_207_books_accepted_65_and_actual_charges_and_abandons_rejected_buy(self):
        api_request = self.api.request

        def partial(method, path, params=None, body=None):
            if method == "POST" and body["transaction_type"] == "BUY":
                self.api.requests.append((method, path, params, body))
                oid = self.api.fill(self.o["key"], 65, "BUY", body["tag"], 25.0)
                self.api.orders[oid]["charges"] = {"total": 17.35}
                return Response(
                    207,
                    {},
                    dict(
                        status="partial_success",
                        data=[{"correlation_id": "1", "order_id": oid}],
                        errors=[{"error_code": "UDAPI1176", "payload": {"quantity": 65}}],
                        summary={"total": 2, "success": 1, "error": 1},
                    ),
                )
            return api_request(method, path, params, body)

        with patch.object(self.api, "request", side_effect=partial):
            self.assertTrue(self.buy())
            self.e.sync_live(force=True)
        self.assertEqual(self.api.qty[self.o["key"]], self.e.s["position"]["quantity"])
        self.assertEqual((self.e.s["position"]["quantity"], self.e.s["cash"]), (65, 48357.65))
        self.assertFalse(self.e.s["position"]["provisional_charges"])
        record = json.loads((self.folder / "live_execution.jsonl").read_text())
        part = record["parts"][0]
        self.assertEqual(
            (part["ids"], part["rejected"][0]["error_code"], part["http_status"]), (["1"], "UDAPI1176", 207)
        )
        self.assertEqual(len(self.posts("BUY")), 1)
        self.assertFalse(self.b.path.exists())

    def test_429_after_acceptance_recovers_tag_honors_retry_after_and_never_reposts(self):
        api_request = self.api.request
        fake_time = [100.0]
        self.b.limiter = OrderLimiter(clock=lambda: fake_time[0])

        def throttle(method, path, params=None, body=None):
            value = api_request(method, path, params, body)
            if method == "POST":
                raise BrokerHTTPError(
                    path,
                    Response(
                        429,
                        {"Retry-After": "7"},
                        {"status": "error", "errors": [{"error_code": "UDAPI10005"}]},
                    ),
                )
            return value

        with patch.object(self.api, "request", side_effect=throttle):
            self.buy(65)
            self.e.sync_live(force=True)
        self.assertEqual(len(self.posts("BUY")), 1)
        self.assertEqual(self.e.s["position"]["quantity"], 65)
        paths = [p for _, p, _, _ in self.api.requests]
        recovery = paths[paths.index("/v3/order/place") + 1:paths.index("/v2/order/details")]
        self.assertIn("/v2/order/retrieve-all", recovery)
        self.assertIn("/v2/order/history", recovery)
        fake_time[0] += 6.99
        with self.assertRaises(RateLimited):
            self.b.cancel("1")
        fake_time[0] += 0.01
        self.b.limiter.reserve()
        self.assertFalse(any(m == "DELETE" for m, *_ in self.api.requests))

    def test_429_delayed_buy_visible_on_second_book_poll_is_booked_once(self):
        original = self.api.request
        reads = []
        elapsed = [100.0]
        self.b.limiter.clock = lambda: elapsed[0]

        def delayed(method, path, params=None, body=None):
            result = original(method, path, params, body)
            if method == "POST":
                return Response(
                    429, {"Retry-After": "7"}, {"status": "error", "errors": [{"errorCode": "UDAPI10005"}]}
                )
            if self.posts("BUY"):
                if path.endswith("/retrieve-all"):
                    reads.append("book")
                    if reads.count("book") == 1:
                        return []
                elif path.endswith("/order/history"):
                    reads.append("history")
                    if reads.count("book") == 1:
                        return []
                elif path.endswith("/short-term-positions"):
                    reads.append("positions")
                    if reads.count("book") == 1:
                        return []
            return result

        with patch.object(self.api, "request", side_effect=delayed):
            with self.assertRaises(PendingExecution):
                self.buy(65)
            self.assertCountEqual(reads, ["book", "history", "positions"])
            self.assertTrue(self.e.summary()["unresolved_buy_intent"])
            self.assertIsNone(self.e.s["position"])
            self.assertEqual(self.b.limiter.until, 107.0)
            self.e = QuickPracticeEngine(self.c, self.folder, self.b)
            with self.assertRaisesRegex(PendingExecution, "unresolved_buy_intent"):
                self.buy(65)
            elapsed[0] += 1.5
            self.e.sync_live(force=True)
            self.e.sync_live(force=True)
        self.assertEqual(len(self.posts("BUY")), 1)
        self.assertEqual(self.e.s["trades_today"], 1)
        self.assertFalse(self.b.unresolved_buy_intent)
        self.assertEqual(
            (self.api.qty[self.o["key"]], self.e.s["position"]["quantity"], self.e.s["cash"]),
            (65, 65, 50000 - 65 * 25 - 40),
        )
        history = json.loads((self.folder / "live_execution.jsonl").read_text())
        self.assertEqual((history["parts"][0]["ids"], history["filled"]), (["1"], 65))
        with self.assertRaises(RateLimited):
            self.b.limiter.reserve()

    def test_429_fill_after_two_empty_polls_beats_a_new_entry_at_nine_seconds(self):
        original = self.api.request
        self.b.limiter.clock = lambda: Clock.now().timestamp()
        posted = {}
        probes = []
        book = "/v2/order/retrieve-all"
        history = "/v2/order/history"
        positions = "/v2/portfolio/short-term-positions"

        def delayed(method, path, params=None, body=None):
            if method == "POST" and path == "/v3/order/place":
                self.api.requests.append((method, path, params, body))
                posted.update(body)
                return Response(
                    429, {"Retry-After": "7"}, {"status": "error", "errors": [{"errorCode": "UDAPI10005"}]}
                )
            if path == "/v2/order/details":
                self.api.requests.append((method, path, params, body))
                return Response(404, {}, {"status": "error", "errors": [{"errorCode": "UDAPI100010"}]})
            result = original(method, path, params, body)
            if posted and path in (book, history, positions):
                probes.append(path)
                if path == history:
                    self.assertEqual(params, {"tag": posted["tag"]})
                if path == book:
                    return []  # The tag history is indexed before the order book.
                if path == history and result:
                    return [{**result[0], "status": "open", "filled_quantity": 0}, *result]
            return result

        with patch.object(self.api, "request", side_effect=delayed):
            with self.assertRaises(PendingExecution):
                self.buy(65)
            empty_polls = []
            for seconds in (7.0, 8.5):
                self.at(NOW + timedelta(seconds=seconds))
                probes.clear()
                with self.assertRaises(PendingExecution):
                    self.e.sync_live(force=True)
                self.assertTrue(self.b.unresolved_buy_intent)
                empty_polls.append(set(probes))
                self.assertIsNone(self.e.s["position"])
            for observed in empty_polls:
                self.assertTrue({book, history, positions}.issubset(observed))

            self.at(NOW + timedelta(seconds=9))
            oid = self.api.fill(self.o["key"], 65, "BUY", posted["tag"], self.api.ask)
            trigger = {**self.ctx, "time": Clock.now().isoformat(), "signal_created": Clock.now().isoformat()}
            self.e.s["pending"] = {"key": self.o["key"], "created": trigger["time"]}
            with self.assertRaisesRegex(PendingExecution, "unresolved_buy_intent"):
                self.e._execute_live("BUY", self.o, 65, trigger)
            probes.clear()
            self.e.sync_live(force=True)
            self.assertTrue({book, history, positions}.issubset(probes))
            with self.assertRaisesRegex(Blocked, "already open"):
                self.e._execute_live("BUY", self.o, 65, trigger)
            self.e.sync_live(force=True)

        self.assertEqual(len(self.posts("BUY")), 1)
        self.assertFalse(self.b.unresolved_buy_intent)
        self.assertIsNone(self.e.s["pending"])
        self.assertEqual(self.e.s["trades_today"], 1)
        self.assertEqual((self.api.qty[self.o["key"]], self.e.s["position"]["quantity"]), (65, 65))
        self.assertEqual(self.e.s["cash"], 50000 - 65 * 25 - 40)
        intent = json.loads((self.folder / "live_execution.jsonl").read_text())
        self.assertEqual((intent["parts"][0]["ids"], intent["filled"]), ([oid], 65))

    def test_startup_1154_latches_and_reports_open_exposure(self):
        self.buy(65)
        self.b.close()
        api_request = self.api.request

        def restricted(method, path, params=None, body=None):
            if method == "OPTIONS":
                raise BrokerHTTPError(
                    path, Response(403, {}, {"status": "error", "errors": [{"errorCode": "UDAPI1154"}]})
                )
            return api_request(method, path, params, body)

        with (
            patch.object(self.api, "request", side_effect=restricted),
            self.assertRaisesRegex(BrokerHTTPError, "UDAPI1154"),
        ):
            self.b.start()
        self.assertFalse(self.b.ready)
        self.assertIn("UDAPI1154", self.b.entry_halt)
        event = json.loads((self.folder / "live_alerts.jsonl").read_text().splitlines()[-1])
        self.assertEqual((event["severity"], event["exposure"][0]["quantity"]), ("CRITICAL", 65))
        with self.assertRaises(Blocked):
            self.b.guard_buy(self.ctx)

    def test_wide_spread_emergency_market_only_for_account_risk(self):
        self.buy()
        self.api.bid, self.api.ask = 24.0, 25.0
        self.e.close(24.0, NOW, "TARGET")
        self.assertFalse(self.posts("SELL"))
        self.e.s["day_start"] += 4000
        self.e.protect_live_on_data_gap(NOW)
        [sell] = self.posts("SELL")
        self.assertEqual(
            (sell["order_type"], sell["market_protection"], sell["price"], sell["slice"]),
            ("MARKET", -1, 0, False),
        )
        self.assertEqual(self.e.s["trades"][-1]["reason"], "ACCOUNT_RISK_EXIT")
        self.assertEqual(self.api.qty[self.o["key"]], 0)
        self.assertIsNone(self.e.s["position"])

    def test_wide_spread_profit_floor_emergency(self):
        self.buy()
        self.e.s.update(daily_floor_active=True, daily_floor=20.0)
        self.api.bid, self.api.ask = 24.0, 25.0
        self.e.protect_live_on_data_gap(NOW)
        self.assertEqual(self.posts("SELL")[0]["market_protection"], -1)
        self.assertEqual(self.e.s["trades"][-1]["reason"], "DAILY_PROFIT_FLOOR")

    def test_1515_preempts_pending_and_books_fill_racing_cancel_before_1525(self):
        api_request = self.api.request
        self.api.partial_next = 0
        cancelled = []

        def race(method, path, params=None, body=None):
            if method == "DELETE":
                self.assertIsNone(self.e.s["pending"])
                self.assertEqual(self.e.s["shutdown_reason"], "FORCE_EXIT_CLOCK")
                self.assertFalse(self.b.entry_allowed())
                row = self.api.orders[params["order_id"]]
                row.update(
                    status="cancelled",
                    filled_quantity=65,
                    average_price=25.0,
                    exchange_timestamp=self.api.timestamp,
                )
                self.api.qty[self.o["key"]] = 65
                cancelled.append(row["order_id"])
                return {"order_id": row["order_id"]}
            result = api_request(method, path, params, body)
            if method == "POST" and body["transaction_type"] == "BUY":
                self.api.orders[result["order_ids"][0]]["status"] = "open"
            return result

        with patch.object(self.api, "request", side_effect=race):
            with self.assertRaises(PendingExecution):
                self.buy()
            self.e.s["pending"] = {"key": self.o["key"]}
            self.at(NOW.replace(hour=15, minute=15, second=0))
            self.api.bid, self.api.ask = 24.0, 25.0
            market = Mock()
            _run_session(self.c, self.folder, market, self.e, None)
            market.snapshot.assert_not_called()
            market.get.assert_not_called()
        self.assertEqual(cancelled, ["1"])
        self.assertEqual([(r["quantity"], r["market_protection"]) for r in self.posts("SELL")], [(65, -1)])
        self.assertEqual(self.e.s["trades"][0]["reason"], "FORCE_EXIT_CLOCK")
        self.assertLess(Clock.now().strftime("%H:%M"), "15:25")
        self.assertTrue(self.e.summary()["flat_verified"])
        self.assertFalse(self.b.path.exists())

    def test_1515_narrow_book_with_one_bid_unit_sells_confirmed_residual_immediately(self):
        self.o["freeze_quantity"] = 65
        self.buy(130)
        self.api.depth = 1
        self.assertLess((self.api.ask - self.api.bid) / self.api.ask, 0.02)
        cutoff = NOW.replace(hour=15, minute=15, second=0, microsecond=0)
        self.at(cutoff)
        self.e.s["pending"] = {"key": self.o["key"]}
        market = Mock()
        with patch("winner_51_bot.time.sleep", side_effect=AssertionError("unexpected polling sleep")):
            _run_session(self.c, self.folder, market, self.e, None)
        market.snapshot.assert_not_called()
        market.get.assert_not_called()
        self.assertIsNone(self.e.s["pending"])
        sells = self.posts("SELL")
        self.assertEqual(
            [(s["quantity"], s["order_type"], s["market_protection"], s["slice"]) for s in sells],
            [(65, "MARKET", -1, False), (65, "MARKET", -1, False)],
        )
        self.assertTrue(all(s["price"] == 0 for s in sells))
        self.assertEqual(self.e.s["trades"][0]["reason"], "FORCE_EXIT_CLOCK")
        self.assertLess(Clock.now(), cutoff + timedelta(minutes=10))
        self.assertEqual(self.api.qty[self.o["key"]], 0)
        self.assertTrue(self.e.summary()["flat_verified"])
        self.assertTrue(all(row["status"] == "complete" for row in self.api.orders.values()))

    def test_expiry_1300_max_hold_falls_back_at_four_percent_spread(self):
        entry = NOW.replace(hour=12, minute=35, second=0, microsecond=0)
        self.at(entry)
        self.o["expiry"] = entry.date().isoformat()
        self.ctx.update(time=entry.isoformat(), signal_created=entry.isoformat())
        self.buy(65)
        self.api.bid, self.api.ask = 24.0, 25.0
        self.assertAlmostEqual((self.api.ask - self.api.bid) / self.api.ask, 0.04)
        self.at(entry + timedelta(minutes=25, seconds=-1))
        self.e.protect_live_on_data_gap(Clock.now())
        self.assertFalse(self.posts("SELL"))
        self.at(entry + timedelta(minutes=25))
        self.e.protect_live_on_data_gap(Clock.now())
        [sell] = self.posts("SELL")
        self.assertEqual(
            (sell["order_type"], sell["quantity"], sell["market_protection"], sell["price"]),
            ("MARKET", 65, -1, 0),
        )
        self.e.sync_live(force=True)
        self.assertEqual(self.e.s["trades"][0]["reason"], "MAX_HOLD_EXIT")
        self.assertIsNone(self.e.s["position"])
        self.assertEqual(self.api.qty[self.o["key"]], 0)
        self.assertTrue(self.e.summary()["flat_verified"])

    def test_morning_expiry_cap_delta_shift_and_ladder(self):
        morning = NOW.replace(hour=11, minute=15)
        self.at(morning)
        self.o["expiry"] = morning.date().isoformat()
        self.ctx.update(time=morning.isoformat(), signal_created=morning.isoformat())
        metrics = {"efficiency": 0.7, "separation": 0.8, "trend": 1}

        def profile(t):
            return effective_profile(self.c, "normal", metrics, self.o["expiry"], t)

        old, mid, late = map(profile, (morning, NOW, NOW.replace(hour=13, minute=0)))
        self.assertEqual(
            (old["max_hold_minutes"], old["entry_end_clock"], old["target_delta"]), (25, "13:30", 0.6)
        )
        self.assertEqual(mid["target_delta"], 0.68)
        self.assertGreater(
            max(lock for gain, lock in late["step_trail_levels"] if gain == 0.15),
            max(lock for gain, lock in mid["step_trail_levels"] if gain == 0.15),
        )
        self.buy(65)
        self.at(morning + timedelta(minutes=24, seconds=59))
        self.e.protect_live_on_data_gap(Clock.now())
        self.assertTrue(self.e.s["position"])
        self.at(morning + timedelta(minutes=25))
        self.e.protect_live_on_data_gap(Clock.now())
        self.assertEqual(self.e.s["trades"][0]["reason"], "MAX_HOLD_EXIT")

    def test_stalled_snapshots_ratchet_ten_percent_peak_then_sell_retracement(self):
        self.buy(65)
        self.api.bid, self.api.ask = 27.5, 27.55
        self.e.protect_live_on_data_gap(NOW)
        self.assertAlmostEqual(self.e.s["position"]["stop"], 25 * 1.035)
        self.assertEqual(self.e.s["position"]["high"], 27.5)
        self.api.bid, self.api.ask = 25.8, 25.85
        self.e.protect_live_on_data_gap(NOW)
        self.assertEqual(self.e.s["trades"][0]["reason"], "TRAIL_STOP")
        self.assertEqual(self.posts("SELL")[0]["order_type"], "LIMIT")

    def test_untagged_carry_position_and_working_order_fail_closed_on_restart(self):
        self.b.close()
        key = "NSE_FO|9999"
        original = self.api.request

        def inventory(method, path, params=None, body=None):
            if path.endswith("/short-term-positions"):
                return [
                    dict(instrument_token=key, trading_symbol="NIFTY 24000 CE", product="D", quantity=-65)
                ]
            if path.endswith("/retrieve-all"):
                return [
                    dict(
                        instrument_token=key,
                        trading_symbol="NIFTY 24000 CE",
                        product="I",
                        quantity=65,
                        order_id="manual-1",
                        status="open",
                        tag=None,
                    )
                ]
            return original(method, path, params, body)

        with (
            patch.object(self.api, "request", side_effect=inventory),
            self.assertRaisesRegex(ReconciliationError, key),
        ):
            self.b.start()
        self.assertTrue(self.b.entry_halt)
        self.assertEqual({(r["product"], r["quantity"]) for r in self.b.exposure}, {("D", -65), ("I", 65)})
        self.assertFalse(self.posts("BUY") or self.posts("SELL"))

    def test_restart_rebuilds_owned_wallet_only_with_matching_durable_evidence(self):
        self.buy(65)
        self.b.close()
        self.e.path.unlink()
        self.b.start()
        e = QuickPracticeEngine(self.c, self.folder, self.b)
        e.sync_live(force=True)
        self.assertEqual((e.s["cash"], e.s["position"]["quantity"]), (48335.0, 65))
        self.b.close()
        e.path.unlink()
        self.api.qty[self.o["key"]] += 65
        with self.assertRaisesRegex(ReconciliationError, "mismatch"):
            self.b.start()
        self.assertFalse(e.path.exists())

    def test_capital_and_daily_stop_budgets_include_funds_and_settled_charges(self):
        self.assertEqual(self.e.budget({**self.o, "ask": 100.0})[0], 65)
        self.assertEqual(self.e.budget({**self.o, "ask": 50.0})[0], 130)
        self.api.bid, self.api.ask = 79.9, 80.0
        self.o.update(bid=79.9, ask=80.0)
        self.ctx["buy_ceiling"] = 80.16
        self.api.funds = 33000.0
        self.b.refresh_funds()
        self.assertEqual(self.e.budget(self.o)[0], 0)
        self.api.funds = 50000.0
        original = self.api.request

        def charged(method, path, params=None, body=None):
            if path.endswith("/profit-loss/charges"):
                return {"charges_breakdown": {"total": 2200.0}}
            return original(method, path, params, body)

        with patch.object(self.api, "request", side_effect=charged):
            self.e.sync_live(force=True)
            self.assertEqual(self.e.budget(self.o)[0], 65)
            with self.assertRaisesRegex(Blocked, "stop-risk headroom"):
                self.buy(130)
        self.assertEqual(self.e.s["broker_risk"]["unreserved_charges"], 2200.0)
        self.assertFalse(self.posts("BUY"))

    def test_pre_dispatch_uses_broker_quoted_round_trip_fees_for_each_child(self):
        self.api.bid, self.api.ask = 79.90, 80.
        self.o.update(bid=self.api.bid, ask=self.api.ask, freeze_quantity=65)
        self.ctx["buy_ceiling"] = 80.16
        self.assertEqual(self.e.budget({**self.o, "ask": 83.50})[0], 65)
        self.assertEqual(self.e.budget(self.o)[0], 130)
        original = self.api.request

        def fees(method, path, params=None, body=None):
            if path.endswith("/charges/brokerage"):
                self.assertEqual(params["quantity"], 65)
                return {"charges": {"total": 65.0}}
            return original(method, path, params, body)

        with patch.object(self.api, "request", side_effect=fees):
            with self.assertRaisesRegex(Blocked, "stressed loss 2552.58"):
                self.buy(130)
            self.assertFalse(self.posts("BUY"))
            self.assertFalse(self.b.path.exists())
            self.assertTrue(self.buy(65))
        self.assertEqual([order["quantity"] for order in self.posts("BUY")], [65])

    def test_live_reservation_honors_exact_stop_and_buffered_capital_boundaries(self):
        self.ctx.update(buy_ceiling=100.20, stop_fraction=.20, planned_risk=2033.90)
        self.assertIn(65, self.b.reserve_buy(self.o, [65], self.ctx))
        self.ctx["planned_risk"] = 2033.89
        with self.assertRaisesRegex(Blocked, "stop-risk headroom 2033.89"):
            self.b.reserve_buy(self.o, [65], self.ctx)
        self.ctx.update(buy_ceiling=80.16, stop_fraction=.10, planned_risk=2500)
        self.e.s.update(cash=37290.39, day_start=37290.39)
        self.e.save()
        with self.assertRaisesRegex(Blocked, "outlay 5290.40 against capital headroom 5290.39"):
            self.b.reserve_buy(self.o, [65], self.ctx)
        self.e.s.update(cash=37290.40, day_start=37290.40)
        self.e.save()
        self.assertIn(65, self.b.reserve_buy(self.o, [65], self.ctx))

    def test_inhibit_immediately_before_buy_post(self):
        original = self.api.request

        def stop_during_quote(method, path, params=None, body=None):
            result = original(method, path, params, body)
            if path.endswith("/quotes"):
                (self.folder / "STOP").touch()
            return result

        with patch.object(self.api, "request", side_effect=stop_during_quote):
            self.assertFalse(self.buy())
        self.assertFalse(self.posts("BUY"))

    def test_degraded_portfolio_rest_each_cycle_and_healthy_throttles(self):
        streams = UpstoxStreams(self.c["streaming"])
        with patch.object(self.b, "reconcile", wraps=self.b.reconcile) as reconcile:
            for _ in range(3):
                self.e.sync_live(force=streams.needs_reconciliation())
            self.assertEqual(reconcile.call_count, 3)
            streams.portfolio_open()
            for _ in range(3):
                self.e.sync_live(force=streams.needs_reconciliation())
            self.assertEqual(reconcile.call_count, 4)
            streams.portfolio_update("bad json")
            for _ in range(3):
                self.e.sync_live(force=streams.needs_reconciliation())
            self.assertEqual(reconcile.call_count, 7)

    def test_unknown_buy_residual_does_not_strand_the_confirmed_long_at_cutoff(self):
        self.o["freeze_quantity"] = 65
        original = self.api.request
        unknown = []

        def lose_second(method, path, params=None, body=None):
            if method == "POST" and body["transaction_type"] == "BUY" and self.posts("BUY"):
                self.api.requests.append((method, path, params, body))
                unknown.append(body)
                raise PendingExecution("ack lost, order temporarily absent from book")
            return original(method, path, params, body)

        with patch.object(self.api, "request", side_effect=lose_second):
            with self.assertRaises(PendingExecution):
                self.buy()
            self.assertEqual(self.e.s["position"]["quantity"], 65)
            self.at(NOW.replace(hour=15, minute=15))
            with self.assertRaises(PendingExecution):
                self.e.priority_square_off(Clock.now(), "FORCE_EXIT_CLOCK")
            self.assertEqual(self.api.qty[self.o["key"]], 0)
            self.assertFalse(self.e.summary()["flat_verified"])
            self.assertTrue(self.b.path.exists())
            self.b.close()
            self.b.start()
            self.e = QuickPracticeEngine(self.c, self.folder, self.b)
            self.api.fill(self.o["key"], 65, "BUY", unknown[0]["tag"], 25.0)
            self.e.priority_square_off(Clock.now(), "FORCE_EXIT_CLOCK")
        self.assertEqual([r["quantity"] for r in self.posts("SELL")], [65, 65])
        self.assertEqual(self.api.qty[self.o["key"]], 0)
        self.assertEqual(self.e.s["trades_today"], 1)
        self.assertEqual(self.e.s["cash"], 50000 - 4 * 40 - 130 * 0.05)
        self.assertTrue(self.e.summary()["flat_verified"])

    def test_confirmed_429_rejection_looks_up_tag_and_requires_fresh_buy(self):
        original = self.api.request
        self.b.limiter.clock = lambda: Clock.now().timestamp()

        def throttled(method, path, params=None, body=None):
            if method == "POST":
                self.api.requests.append((method, path, params, body))
                raise BrokerHTTPError(
                    path, Response(429, {}, {"status": "error", "errors": [{"errorCode": "UDAPI10005"}]})
                )
            if path == "/v2/order/history":
                self.api.requests.append((method, path, params, body))
                return Response(404, {}, {"status": "error", "errors": [{"errorCode": "UDAPI100010"}]})
            return original(method, path, params, body)

        with patch.object(self.api, "request", side_effect=throttled):
            with self.assertRaises(PendingExecution):
                self.buy()
            for seconds in (1, 2.5, 29.999):
                self.at(NOW + timedelta(seconds=seconds))
                with self.assertRaises(PendingExecution):
                    self.e.sync_live(force=True)
                self.assertTrue(self.b.unresolved_buy_intent)
            self.at(NOW + timedelta(seconds=30))
            self.e.s["pending"] = {"key": self.o["key"], "created": NOW.isoformat()}
            self.e.sync_live(force=True)
            self.e.sync_live(force=True)
            self.b.close()
            self.b = LiveUpstoxBroker(self.c, self.folder, transport=self.api)
            self.b.start()
            self.addCleanup(self.b.close)
            self.e = QuickPracticeEngine(self.c, self.folder, self.b)
            with self.assertRaisesRegex(Blocked, "Buy signal already submitted"):
                self.buy()

        self.assertIsNone(self.e.s["position"])
        recovery = [path for _, path, _, _ in self.api.requests]
        recovery = recovery[recovery.index("/v3/order/place") + 1 :]
        self.assertTrue(
            {"/v2/order/retrieve-all", "/v2/order/history", "/v2/portfolio/short-term-positions"}.issubset(
                recovery
            )
        )
        self.assertEqual(len(self.posts("BUY")), 1)
        self.assertIsNone(self.e.s["pending"])
        self.assertFalse(self.b.path.exists())
        self.assertEqual(self.e.s["cash"], 50000)

    def test_every_order_endpoint_shares_account_mutation_quota(self):
        self.b.limiter = OrderLimiter(clock=lambda: 100.0)
        endpoints = [
            ("POST", "/v3/order/place"),
            ("PUT", "/v3/order/modify"),
            ("DELETE", "/v3/order/cancel"),
            ("POST", "/v2/order/multi/place"),
            ("POST", "/v2/order/positions/exit"),
        ]
        with patch.object(self.api, "request", return_value={}) as call:
            for method, path in endpoints * 2:
                self.b._request(method, path)
            for method, path in endpoints:
                with self.assertRaises(RateLimited):
                    self.b._request(method, path)
            self.assertEqual(call.call_count, 10)

    def test_streamed_peak_and_retracement_between_rest_risk_cycles(self):
        streams = UpstoxStreams(self.c["streaming"])
        self.e.streams = streams
        streams.subscribe([self.o["key"]])
        self.buy(65)
        for i, bid in enumerate((27.5, 25.8), 1):
            ts = int((NOW + timedelta(seconds=i)).timestamp() * 1000)
            levels = {"bidAskQuote": [{"bidP": bid, "askP": bid + 0.05, "bidQ": 65, "askQ": 65}]}
            streams.receive(
                {
                    "currentTs": ts,
                    "feeds": {
                        self.o["key"]: {
                            "fullFeed": {"marketFF": {"ltpc": {"ltp": bid}, "marketLevel": levels}}
                        }
                    },
                }
            )
        self.at(NOW + timedelta(seconds=3))
        self.api.bid, self.api.ask = 25.9, 25.95
        self.e.protect_live_on_data_gap(Clock.now())
        self.assertEqual(self.e.s["trades"][-1]["reason"], "TRAIL_STOP")
        self.assertEqual(self.e.s["trades"][-1]["exit"], 25.9)

    def test_settled_day_charges_need_all_account_fo_trade_ids_and_apply_once(self):
        self.buy(65)
        self.e.sync_live(force=True)
        self.e.close(self.api.bid, NOW, "TARGET")
        self.e.sync_live(force=True)
        self.at(NOW + timedelta(days=1))
        original = self.api.request
        owned = [
            dict(
                segment="FO",
                trade_date=NOW.date().isoformat(),
                trade_id="EX-" + oid,
                quantity=row["filled_quantity"],
                transaction_type=row["transaction_type"],
            )
            for oid, row in self.api.orders.items()
        ]
        records = owned + [{**owned[0], "trade_id": "MANUAL"}]

        def settled(method, path, params=None, body=None):
            if path.endswith("/historical-trades"):
                return Response(
                    200,
                    {},
                    {
                        "status": "success",
                        "data": records,
                        "meta_data": {"page": {"total_records": len(records), "total_pages": 1}},
                    },
                )
            if path.endswith("/profit-loss/charges") and params["from_date"] == NOW.strftime("%d-%m-%Y"):
                return {"charges_breakdown": {"total": 52.37}}
            return original(method, path, params, body)

        cash = self.e.s["cash"]
        with patch.object(self.api, "request", side_effect=settled):
            self.e.sync_live(force=True)
            self.assertEqual(self.e.s["cash"], cash)
            records.pop()
            self.b.last_evidence.clear()
            self.e.sync_live(force=True)
            self.e.sync_live(force=True)
        self.assertAlmostEqual(self.e.s["cash"], cash + 80 - 52.37)
        self.assertEqual(self.e.s["fee_settlements"][NOW.date().isoformat()]["actual"], 52.37)

    def test_zero_broker_quantity_without_terminal_sell_is_unconfirmed(self):
        self.buy(65)
        original = self.api.request

        def still_working(method, path, params=None, body=None):
            result = original(method, path, params, body)
            if method == "POST":
                self.api.orders[result["order_ids"][0]]["status"] = "open"
            return result

        with (
            patch.object(self.api, "request", side_effect=still_working),
            self.assertRaises(PendingExecution),
        ):
            self.e.close(24.95, NOW, "TARGET")
        self.assertEqual(self.api.qty[self.o["key"]], 0)
        self.assertFalse(self.e.summary()["flat_verified"])
        self.assertFalse(self.e.s["trades"])
        self.api.orders["2"]["status"] = "complete"
        self.e.sync_live(force=True)
        self.assertTrue(self.e.summary()["flat_verified"])
        self.assertEqual(len(self.e.s["trades"]), 1)
        self.assertEqual(len(self.posts("SELL")), 1)

    def test_cutoff_while_full_snapshot_is_stalled(self):
        self.buy(65)
        self.at(NOW.replace(hour=15, minute=14, second=59))
        self.c["poll_seconds"] = 0.05
        release = threading.Event()
        market = Mock()

        def stall(pinned_keys):
            self.at(NOW.replace(hour=15, minute=15, second=0))
            release.wait(5)
            return {}

        market.snapshot.side_effect = stall
        try:
            _run_session(self.c, self.folder, market, self.e, None)
        finally:
            release.set()
        market.snapshot.assert_called_once()
        self.assertEqual(self.e.s["trades"][-1]["reason"], "FORCE_EXIT_CLOCK")
        self.assertTrue(self.e.summary()["flat_verified"])

    def test_partial_acceptance_rejects_an_entirely_unaccepted_batch(self):
        original = self.api.request

        def reject(method, path, params=None, body=None):
            if method == "POST":
                self.api.requests.append((method, path, params, body))
                return Response(
                    207,
                    {},
                    {
                        "status": "partial_success",
                        "data": [],
                        "errors": [{"error_code": "UDAPI1176"}],
                        "summary": {"total": 1, "success": 0, "error": 1, "payload_error": 0},
                    },
                )
            return original(method, path, params, body)

        with patch.object(self.api, "request", side_effect=reject):
            self.assertFalse(self.buy())
        self.assertFalse(self.b.path.exists())
        self.assertEqual(self.e.s["cash"], 50000.0)
        record = json.loads((self.folder / "live_execution.jsonl").read_text())
        self.assertEqual(record["parts"][0]["rejected"][0]["error_code"], "UDAPI1176")

    def test_freeze_rounds_down_contract_and_hard_limits_even_if_config_is_looser(self):
        self.b.settings.update(freeze_quantity=10000, max_lots_per_slice=100, auto_slice=True)
        for lot, freeze, qty, expected in (
            (65, 700, 1300, [650, 650]),
            (65, 5000, 1820, [1755, 65]),
            (25, 5000, 700, [675, 25]),
            (75, 5000, 1800, [1725, 75]),
        ):
            self.assertEqual(self.b.slice_sizes({"lot": lot, "freeze_quantity": freeze}, qty), expected)

    def test_egress_mismatch_and_missing_entitlements_fail_without_order(self):
        self.b.close()
        original = self.api.request
        for broken in ("products", "exchanges", "order_types", "ip"):

            def invalid(method, path, params=None, body=None):
                value = original(method, path, params, body)
                if path.endswith("/profile") and broken != "ip":
                    value[broken] = []
                if path.endswith("/user/ip") and broken == "ip":
                    return {"primary_ip": "192.0.2.11"}
                return value

            with (
                self.subTest(broken=broken),
                patch.object(self.api, "request", side_effect=invalid),
                self.assertRaises(ReconciliationError),
            ):
                self.b.start()
        self.assertFalse(self.posts("BUY") or self.posts("SELL"))


class TransportAndConfig(unittest.TestCase):
    def test_status_headers_and_endpoint_envelopes_survive_http(self):
        http = UpstoxHTTP("offline", config()["execution"])
        for code in (200, 207, 403, 429, 503):
            errors = [{"errorCode": x} for x in ("UDAPI1154", "UDAPI1158", "UDAPI1176", "UDAPI10005")]
            body = dict(
                status="partial_success" if code == 207 else "success" if code == 200 else "error",
                data=[{"order_id": "xy", "correlation_id": "a"}],
                errors=errors,
                summary={"total": 2},
            )
            raw = io.BytesIO(json.dumps(body).encode())
            if code >= 400:
                effect = urllib.error.HTTPError("https://offline", code, "test", {"Retry-After": "7"}, raw)
                with (
                    patch("urllib.request.urlopen", side_effect=effect),
                    self.assertRaises(BrokerHTTPError) as caught,
                ):
                    http.request("POST", "/v3/order/place", body={})
                response = caught.exception.response
            else:
                raw.status, raw.headers = code, {"Retry-After": "7"}
                with patch("urllib.request.urlopen", return_value=raw):
                    response = http.request("POST", "/v3/order/place", body={})
            self.assertEqual(
                (response.status, response.envelope, response.headers["retry-after"]), (code, body, "7")
            )
            self.assertEqual(response.codes, {x["errorCode"] for x in errors})

    def test_token_lifetime_and_synthetic_only_benchmark(self):
        now = NOW.timestamp()
        for exp, iat, ok in (
            (now + 3600, now - 1800, True),
            (now - 1, now - 86400, False),
            (now + 86400 * 365, now, False),
            (now + 3600, now - 86400 * 300, False),
        ):
            payload = (
                base64.urlsafe_b64encode(json.dumps(dict(exp=exp, iat=iat)).encode()).decode().rstrip("=")
            )
            http = UpstoxHTTP("header." + payload + ".signature", config()["execution"])
            if ok:
                http.validate_daily_token(NOW)
            else:
                with self.assertRaises(ReconciliationError):
                    http.validate_daily_token(NOW)
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(Blocked):
                QuickPracticeEngine(config(), tmp, strategy_benchmark=True)
            engine = QuickPracticeEngine(config(), tmp, replay=True, strategy_benchmark=True)
            with self.assertRaisesRegex(Blocked, "synthetic"):
                engine.step({**snapshot(), "source": "upstox-fast-1m-v02"})

    def test_three_rolling_order_limits_and_restart(self):
        for span, limit in OrderLimiter.windows:
            with self.subTest(span=span), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "limiter.json"
                now = [5000.0]
                limiter = OrderLimiter(path, lambda: now[0])
                limiter.requests = [now[0] - span + 0.25] * limit
                limiter.save()
                restarted = OrderLimiter(path, lambda: now[0])
                with self.assertRaises(RateLimited):
                    restarted.reserve()
                now[0] += 0.25
                restarted.reserve()
        limiter = OrderLimiter(clock=lambda: 0)
        limiter.throttled(None)
        first = limiter.until
        for _ in range(10):
            limiter.throttled(None)
        self.assertEqual((first, limiter.until), (1, 30))

    def test_immutable_risk_and_native_exit_config(self):
        original = json.loads((HERE / "config_50k.json").read_text())
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            for key, value in (
                ("capital_floor", 1),
                ("safety_buffer", 1),
                ("daily_loss_limit", 100000),
                ("max_premium_loss_fraction", 0.46),
            ):
                for section in ("low_vix_regime", "spike", "expiry_overlay", "tick"):
                    c = copy.deepcopy(original)
                    profile = c if section == "low_vix_regime" else c["adaptive_routing"]
                    profile[section][key] = value
                    path.write_text(json.dumps(c))
                    with self.subTest(section=section, key=key), self.assertRaises(Blocked):
                        load_fast_config(path)
                    with self.assertRaises(Blocked):
                        effective_profile(c, "spike", {"efficiency": 1.0, "separation": 1.0}, None, NOW)
            original["execution"]["native_risk_exit"] = True
            path.write_text(json.dumps(original))
            with self.assertRaisesRegex(Blocked, "freeze"):
                load_fast_config(path)
