"""Exercise broker and stream boundaries with exchange-shaped messages and no account access."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

from core import Blocked, INDEX, IST
from fast_practice import FastUpstox, QuickPracticeEngine
from live_broker import LiveUpstoxBroker, PendingExecution, ReconciliationError
from streaming import UpstoxStreams
from test_adaptive import HERE, NOW, config, signal, snapshot


class ExchangeClock(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW + timedelta(seconds=3)


class ExchangeDouble:
    """Return exchange quantities and fill averages independently of the strategy wallet."""

    def __init__(self):
        self.account = uuid.uuid4().hex
        self.funds = 1_000_000.
        self.orders = {}
        self.qty = {}
        self.requests = []
        self.lost_ack = False
        self.partial_next = None
        self.depth = 10000
        self.ask, self.bid = 100.0, 99.6
        self.timestamp = ExchangeClock.now(IST).isoformat()
        self.freeze = 1755

    def validate_daily_token(self, now):
        return None

    def egress_ip(self):
        return "192.0.2.10"

    def fill(self, key, qty, side, tag, price):
        oid = str(len(self.orders) + 1)
        filled = qty if self.partial_next is None else min(qty, self.partial_next)
        self.partial_next = None
        self.qty[key] = self.qty.get(key, 0) + (filled if side == "BUY" else -filled)
        self.orders[oid] = dict(
            order_id=oid,
            instrument_token=key,
            transaction_type=side,
            product="I",
            quantity=qty,
            filled_quantity=filled,
            average_price=price,
            status="complete" if qty == filled else "cancelled",
            tag=tag,
            exchange_timestamp=self.timestamp,
        )
        return oid

    def request(self, method, path, params=None, body=None):
        self.requests.append((method, path, params, body))
        if path.endswith("/profile"):
            return dict(user_id=self.account, is_active=True, exchanges=["NFO"], products=["I"], order_types=["LIMIT"])
        if path.endswith("/user/ip"):
            return {"primary_ip": self.egress_ip()}
        if method == "OPTIONS":
            return {}
        if path.endswith("/get-funds-and-margin"):
            return {"available_to_trade": {"cash_available_to_trade": {"total": self.funds}}}
        if path.endswith("/profit-loss/charges"):
            return {"charges_breakdown": {"total": 0.0}}
        if path.endswith("/charges/brokerage"):
            return {"charges": {"total": 20.0}}
        if path.endswith("/short-term-positions"):
            return [dict(instrument_token=k, quantity=v, product="I") for k, v in self.qty.items()]
        if path.endswith("/retrieve-all"):
            return list(self.orders.values())
        if path.endswith("/order/history"):
            return [row for row in self.orders.values() if row["tag"] == params["tag"]]
        if path.endswith("/quotes"):
            k = params["instrument_key"]
            return {
                k: dict(
                    instrument_token=k,
                    timestamp=self.timestamp,
                    depth={
                        "buy": [dict(price=self.bid, quantity=self.depth)],
                        "sell": [dict(price=self.ask, quantity=self.depth)],
                    },
                )
            }
        if path.endswith("/place"):
            k = body["instrument_token"]
            side = body["transaction_type"]
            q = body["quantity"]
            sizes = [min(self.freeze, q - i) for i in range(0, q, self.freeze)] if body["slice"] else [q]
            ids = [self.fill(k, x, side, body["tag"], self.ask if side == "BUY" else self.bid) for x in sizes]
            if self.lost_ack:
                self.lost_ack = False
                raise PendingExecution("Transport timeout after accepting order")
            return {"order_ids": ids}
        if path.endswith("/order/trades"):
            row = self.orders[params["order_id"]]
            return [{**row, "trade_id": "EX-" + row["order_id"], "quantity": row["filled_quantity"]}] if row["filled_quantity"] else []
        if path.endswith("/details"):
            return self.orders[params["order_id"]]
        if path.endswith("/positions/exit"):
            assert params["segment"] == "NSE_FO"
            k = next(v["instrument_token"] for v in self.orders.values() if v["tag"] == params["tag"])
            return {"order_ids": [self.fill(k, self.qty[k], "SELL", None, self.bid)]}
        raise AssertionError(path)


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = patch.dict(os.environ, XDG_STATE_HOME=self.tmp.name)
        env.start()
        self.addCleanup(env.stop)
        self.c = config()
        self.api = ExchangeDouble()
        self.b = LiveUpstoxBroker(self.c, self.tmp.name, transport=self.api)
        self.clock = patch("live_broker.datetime", ExchangeClock)
        self.clock.start()
        self.addCleanup(self.clock.stop)
        self.b.start()
        self.addCleanup(self.b.close)
        self.option = next(o for o in snapshot()["options"] if o["kind"] == "CE")
        self.ctx = dict(
            time=NOW.isoformat(),
            signal_created=NOW.isoformat(),
            entry_end_clock="14:00",
            contract=self.option,
            vix=16.0,
            setup="1M_MOMENTUM",
            regime="normal",
            buy_ceiling=100.2,
            stop_fraction=0.1,
            target_fraction=0.32,
        )

    def test_live_path_only_books_confirmed_partial_fills(self):
        self.api.bid, self.api.ask = 79.6, 80.0
        e = QuickPracticeEngine(self.c, self.tmp.name, self.b)
        e.s["day"] = NOW.date().isoformat()
        self.api.partial_next = 65
        with patch("fast_practice.evaluate_fast", signal):
            with self.assertRaisesRegex(Blocked, "requires an Upstox"):
                e.step(snapshot(), NOW)
            e.step({**snapshot(premium=80.0), "source": "upstox-fast-1m-v02"}, NOW)
            t = NOW + timedelta(seconds=2.5)
            e.step({**snapshot(t, premium=80.0), "source": "upstox-fast-1m-v02"}, t)
        p = e.s["position"]
        self.assertEqual((p["quantity"], p["entry"], e.s["cash"]), (65, 80.0, 44760.0))
        self.assertTrue((Path(self.tmp.name) / "live_state.json").exists())
        self.assertEqual(e.summary()["mode"], "LIVE")
        self.api.bid, self.api.ask = 90.0, 90.4
        e.close(1.0, t, "TARGET")
        self.assertEqual(e.s["trades"][0]["net_pnl"], 570.0)
        self.assertEqual(e.s["cash"], 50570.0)
        self.assertEqual(e.s["position"], None)
        with self.assertRaises(Blocked):
            QuickPracticeEngine(self.c, self.tmp.name)

    def test_lost_ack_restart_and_exactly_once_wallet(self):
        self.api.bid, self.api.ask = 79.6, 80.0
        self.option.update(bid=79.6, ask=80.0)
        self.ctx["buy_ceiling"] = 80.16
        e = QuickPracticeEngine(self.c, self.tmp.name, self.b)
        e.s["day"] = NOW.date().isoformat()
        self.api.lost_ack = True
        with self.assertRaises(PendingExecution):
            e._execute_live("BUY", self.option, 130, self.ctx)
        with self.assertRaises(PendingExecution):
            self.b.execute("BUY", self.option, 130, None, self.ctx)
        restarted = QuickPracticeEngine(self.c, self.tmp.name, self.b)
        with patch.object(self.b, "acknowledge", side_effect=OSError("crash after wallet save")):
            with self.assertRaises(OSError):
                restarted.sync_live(force=True)
        restarted = QuickPracticeEngine(self.c, self.tmp.name, self.b)
        restarted.sync_live(force=True)
        self.assertEqual(
            (restarted.s["trades_today"], restarted.s["position"]["quantity"], restarted.s["cash"]),
            (1, 130, 39560.0),
        )
        self.assertEqual(sum(x[0] == "POST" and x[1].endswith("/place") for x in self.api.requests), 1)
        self.api.partial_next = 65
        restarted.close(1.0, NOW, "STOP")
        self.assertEqual(restarted.s["position"]["quantity"], 65)
        self.assertEqual(restarted.s["position"]["exit_pending_reason"], "STOP")
        restarted.close(1.0, NOW, "STOP")
        self.assertEqual(restarted.s["trades"][0]["charges"], 120.0)
        self.assertAlmostEqual(restarted.s["cash"] - 50000, restarted.s["trades"][0]["net_pnl"])

    def test_freeze_limit_auto_slice_tick_rounding_and_position_exit(self):
        self.c.update(initial_wallet=1_000_000., daily_loss_limit=300_000., planned_risk=50_000.)
        self.api.freeze = 650
        self.option["freeze_quantity"] = 650
        self.assertEqual(self.b.slice_sizes(self.option, 1950), [650, 650, 650])
        self.assertEqual(self.b.limit_price("BUY", 99.6, 100, 0.05, 100.2), 100.10)
        a = self.b.execute("BUY", self.option, 1950, None, self.ctx)
        self.assertEqual(a["filled"], 1950)
        self.assertTrue(all(o["quantity"] <= 650 for o in self.api.orders.values()))
        self.assertEqual(a["fees"], 120.0)
        self.b.acknowledge(a)
        self.b.settings["auto_slice"] = False
        self.assertEqual(self.b.slice_sizes(self.option, 1950), [650, 650, 650])
        p = dict(
            key=self.option["key"], quantity=1950, original_quantity=1950, entry_tags=["multiple", "tags"]
        )
        a = self.b.execute("SELL", self.option, 1950, p, {"time": NOW.isoformat(), "reason": "TARGET"})
        self.assertTrue(
            all(
                not r[3]["slice"]
                for r in self.api.requests
                if r[0] == "POST" and r[1].endswith("/place") and r[3]["transaction_type"] == "SELL"
            )
        )
        self.b.acknowledge(a)
        self.b.settings["native_risk_exit"] = True
        a = self.b.execute("BUY", self.option, 65, None, self.ctx)
        self.b.acknowledge(a)
        p = dict(
            key=self.option["key"],
            entered=NOW.isoformat(),
            quantity=65,
            original_quantity=65,
            entry_tags=[a["parts"][0]["tag"]],
        )
        a = self.b.execute("SELL", self.option, 65, p, {"time": NOW.isoformat(), "reason": "SESSION_OR_KILL"})
        self.assertEqual((a["filled"], a["native"]), (65, False))

    def test_reconcile_ownership_and_spread(self):
        k = self.option["key"]
        self.api.qty[k] = 65
        with self.assertRaises(ReconciliationError):
            self.b.execute("BUY", self.option, 65, None, self.ctx)
        self.assertFalse(any(x[0] == "POST" for x in self.api.requests))
        self.api.qty[k] = 0
        self.b.close()
        self.b.start()
        self.api.ask = 115
        a = self.b.execute("BUY", self.option, 65, None, self.ctx)
        self.assertEqual(a["filled"], 0)
        self.b.acknowledge(a)
        self.assertFalse(any(x[0] == "POST" for x in self.api.requests))
        self.api.lost_ack = True
        self.api.ask = 100
        with self.assertRaises(PendingExecution):
            self.b.execute("BUY", self.option, 65, None, self.ctx)
        self.api.orders = {}
        with self.assertRaises(PendingExecution):
            self.b.resolve()
        self.assertEqual(sum(x[0] == "POST" for x in self.api.requests), 1)

    def test_unconfirmed_live_cli_rejected_before_credentials(self):
        for args in (
            ["run", "--mode", "live"],
            ["replay", "--mode", "live", "--confirm-live"],
            ["run", "--confirm-live"],
        ):
            result = subprocess.run(
                [sys.executable, "-B", str(HERE / "winner_51_bot.py"), *args],
                capture_output=True,
                text=True,
                env={**os.environ, "UPSTOX_ACCESS_TOKEN": ""},
            )
            self.assertEqual(result.returncode, 2)
            self.assertNotIn("missing.", result.stderr)

    def test_open_child_is_cancelled_then_recovered_once(self):
        original_request = self.api.request
        self.api.partial_next = 0
        self.b.settings["status_timeout_seconds"] = 0

        def request(method, path, params=None, body=None):
            if method == "DELETE":
                self.api.orders[params["order_id"]]["status"] = "cancelled"
                return {"order_id": params["order_id"]}
            result = original_request(method, path, params, body)
            if path.endswith("/place"):
                self.api.orders[result["order_ids"][0]]["status"] = "open"
            return result

        with patch.object(self.api, "request", side_effect=request):
            with self.assertRaisesRegex(PendingExecution, "after cancel"):
                self.b.execute("BUY", self.option, 65, None, self.ctx)
            result = self.b.resolve()
            self.b.acknowledge(result)
        self.assertEqual((result["filled"], result["fees"]), (0, 0.0))
        self.assertEqual(sum(m == "POST" and p.endswith("/place") for m, p, _, _ in self.api.requests), 1)


class StreamTests(unittest.TestCase):
    def test_sdk_v3_binary_and_portfolio_decode(self):
        try:
            import upstox_client as sdk
            from upstox_client.feeder.proto import MarketDataFeedV3_pb2 as pb
        except ImportError:
            self.skipTest("Optional Upstox SDK unavailable")
        streams = UpstoxStreams(config()["streaming"])
        key = "NSE_FO|100"
        streams.subscribe([key])
        streams.market_open()
        ms = int(NOW.timestamp() * 1000)
        feed = pb.FeedResponse(currentTs=ms)
        idx = feed.feeds[INDEX].fullFeed.indexFF
        idx.ltpc.ltp = 25000
        idx.ltpc.ltt = ms
        mf = feed.feeds[key].fullFeed.marketFF
        mf.ltpc.ltp = 100
        mf.marketLevel.bidAskQuote.add(bidP=99.8, bidQ=65, askP=100.0, askQ=130)
        client = sdk.ApiClient(sdk.Configuration())
        stream = sdk.MarketDataStreamerV3(client, [], "full")
        stream.on("message", streams.receive)
        stream.handle_message(None, feed.SerializeToString())
        q, ticks = streams.read([INDEX, key], NOW)
        self.assertEqual(q[key]["depth"]["buy"][0], dict(price=99.8, quantity=65))
        self.assertEqual(ticks[-1]["ltp"], 25000)
        self.assertFalse(streams.read([key], NOW + timedelta(seconds=6))[0])
        portfolio = sdk.PortfolioDataStreamer(client, order_update=True, position_update=True)
        portfolio.on("message", streams.portfolio_update)
        streams.portfolio_event.clear()
        portfolio.handle_message(None, '{"update_type":"position"}')
        self.assertTrue(streams.portfolio_event.is_set())

    def test_snapshot_falls_back_per_key_and_on_disconnect(self):
        st = UpstoxStreams(config()["streaming"])
        st.market_open()
        ms = int(NOW.timestamp() * 1000)
        # At 25 ticks/s a sample-count cap would shorten the original 20-second window.
        for ts in range(ms - 20_000, ms + 1, 40):
            st.receive({"currentTs": ts, "feeds": {INDEX: {"ltpc": {"ltp": 25000, "ltt": ts}}}})
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, UPSTOX_ACCESS_TOKEN="offline-test"):
            path = Path(tmp) / "members.json"
            path.write_text(
                json.dumps(
                    dict(
                        membership_as_of=NOW.isoformat(), members=[{"key": f"NSE_EQ|{i}"} for i in range(50)]
                    )
                )
            )
            api = FastUpstox(path, config=config(), stream=st)
            api._refresh_status = Mock(return_value="NORMAL_OPEN")
            api._refresh_contracts = Mock(return_value=("2026-01-12", {}))
            api._refresh_chain = Mock(return_value=[])
            api._refresh_bars = Mock(return_value=snapshot()["bars"])

            def rest(path, params):
                return {
                    k: dict(
                        instrument_token=k,
                        last_price=25000 if k == INDEX else 16,
                        timestamp=NOW.isoformat(),
                        ohlc=dict(open=15, close=15),
                    )
                    for k in params["instrument_key"].split(",")
                }

            api.get = Mock(side_effect=rest)
            with patch("fast_practice.datetime", ExchangeClock):
                a = api.snapshot()
                self.assertEqual(a["quote_transport"], "hybrid")
                self.assertEqual(a["spot_live"]["source"], "ws")
                self.assertTrue(all(t["source"] == "ws" for t in a["ticks"]))
                self.assertEqual(len(a["ticks"]), 501)
                self.assertNotIn(INDEX, api.get.call_args.args[1]["instrument_key"].split(","))
                st.online = False
                b = api.snapshot()
                self.assertEqual(b["quote_transport"], "rest")
                self.assertEqual(b["spot_live"]["source"], "rest")
                self.assertEqual(len(b["breadth"]["quotes"]), 50)
                self.assertEqual(b["ticks"], a["ticks"])
