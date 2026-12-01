"""Offline regressions for routing, protections and the shared entry path."""

import math
import tempfile
import unittest
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from adaptive import effective_profile, profile_name, regime_metrics
from core import INDEX, IST, option_ok
from fast_practice import QuickPracticeEngine, evaluate_fast, load_fast_config

HERE = Path(__file__).resolve().parent
NOW = datetime(2026, 1, 5, 11, 30, 30, tzinfo=IST)


def config():
    return load_fast_config(HERE / "config_fast_practice_50k.json")


def funded_config():
    """Allow the ₹100 test contract to exercise two-lot strategy mechanics."""
    return {**config(), "daily_loss_limit": 16000.0}


def snapshot(when=NOW, shape="momentum", side=1):
    start = when.replace(hour=9, minute=15, second=0, microsecond=0)
    count = int((when - start).total_seconds() // 60)
    phase = 3 if shape == "morning" else 0
    period = 5 if shape == "tick" else 4
    moves = [1.5 * i + 7 * math.sin((i + phase) * 2 * math.pi / period) for i in range(count)]
    if shape == "flag":
        tail = (7, 0, 22, 11, 34, 25, 42, 32, 56, 46, 61, 55, 60, 54, 62)
        moves[-len(tail) :] = [moves[-len(tail) - 1] + x for x in tail]
    closes = [round(25000 + side * x, 2) for x in moves]
    bars = []
    for i, cl in enumerate(closes):
        op = closes[max(0, i - 1)]
        bars.append(
            dict(
                timestamp=(start + timedelta(minutes=i)).isoformat(),
                open=op,
                high=max(op, cl) + 2,
                low=min(op, cl) - 2,
                close=cl,
                volume=0,
            )
        )
    ts = when.isoformat()
    expiry = (when.date() + timedelta(days=7)).isoformat()
    opts = []
    for j in range(-2, 3):
        for kind in ("CE", "PE"):
            desired = kind == ("CE" if side == 1 else "PE")
            opts.append(
                dict(
                    key=f"NSE_FO|{100 + j * 2 + int(kind == 'CE')}",
                    kind=kind,
                    strike=25000 + side * 200 + j * 50,
                    expiry=expiry,
                    lot=65,
                    bid=99.6,
                    ask=100.0,
                    bid_qty=650,
                    ask_qty=650,
                    underlying=INDEX,
                    tick_size=0.05,
                    freeze_quantity=1755,
                    oi=30000 if desired else 38000,
                    volume=50000,
                    quote_time=ts,
                    greeks=dict(
                        delta=(0.60 if kind == "CE" else -0.60), theta=-2, gamma=0.001, vega=2, iv=16.0
                    ),
                )
            )
    rows = [
        dict(key=str(i), last=1000.0 + side, day_open=1000.0 + 2 * side, previous_close=1000.0, timestamp=ts)
        for i in range(50)
    ]
    ticks = [
        dict(
            timestamp=(when - timedelta(seconds=5 - 2.5 * i)).isoformat(),
            ltp=closes[-1] + (i - 2) * (3.5 * side if shape == "tick" else 0),
        )
        for i in range(3)
    ]
    return dict(
        timestamp=ts,
        collected_from=ts,
        underlying=INDEX,
        market_status="NORMAL_OPEN",
        source="synthetic-fast-test-only",
        bars=bars,
        options=opts,
        spot_live=dict(ltp=closes[-1], timestamp=ts),
        ticks=ticks,
        vix=dict(timestamp=ts, value=16.0),
        breadth=dict(timestamp=ts, quotes=rows),
    )


def history():
    return deque([(NOW - timedelta(minutes=16), {str(i): 1000.0 for i in range(50)})], maxlen=40)


def signal(snap, cfg):
    return dict(
        direction=1,
        setup_type="FAST_TICK_BREAKOUT",
        features={"spot_live": snap["spot_live"]["ltp"]},
        confirmations={"fast_tick_eligible": True},
    )


def websocket_snapshot(*args, **kwargs):
    s = snapshot(*args, **kwargs)
    s["source"] = "upstox-fast-1m-v02"
    s["spot_live"]["source"] = "ws"
    for tick in s["ticks"]:
        tick["source"] = "ws"
    return s


class RegimeTests(unittest.TestCase):
    def test_boundaries_and_spike_precedence(self):
        c = config()
        metrics = dict(atr_ratio=1.0, efficiency=0.5, separation=0.8, crosses=0)
        self.assertEqual(
            [profile_name(c, v, metrics) for v in (9, 10.499, 10.5, 13.99, 14, 20.5, 20.501, 40)],
            ["ultra_low", "ultra_low", "low_vix", "low_vix", "normal", "normal", "spike", "spike"],
        )
        chop = {**metrics, "efficiency": 0.24, "crosses": 4}
        self.assertEqual(profile_name(c, 16, chop), "chop")
        self.assertEqual(profile_name(c, 16, {**chop, "atr_ratio": 1.81}), "spike")
        self.assertEqual(profile_name(c, 9.99, {**chop, "atr_ratio": 1.81}), "spike")
        self.assertEqual(profile_name(c, 16, {**chop, "crosses": 3}), "normal")
        bars = snapshot()["bars"]
        for b in bars[-15:]:
            b["high"] += 90
            b["low"] -= 90
        self.assertGreater(regime_metrics(bars, c["adaptive_routing"])["atr_ratio"], 1.8)
        self.assertEqual(c, load_fast_config(HERE / "config_50k.json"))

    def test_primary_soft_failure_releases_both_fallbacks_but_hard_veto_wins(self):
        c = config()
        c["ema_sep_atr_min"] = 10.0
        for shape, setup in (("morning", "MORNING_TWAP_BRK"), ("flag", "G_FLAG_BRK")):
            for side in (1, -1):
                s = snapshot(shape=shape, side=side)
                d = evaluate_fast(s, c, history())
                self.assertEqual(d["primary_setup"], "1M_MOMENTUM")
                self.assertIn("LOW_5M_EMA_SEPARATION", d["primary_vetoes"])
                self.assertEqual((d["setup_type"], d["direction"]), (setup, side))
                s["breadth"]["quotes"] = s["breadth"]["quotes"][:44]
                d = evaluate_fast(s, c, history())
                self.assertEqual(d["direction"], 0)
                self.assertIn("BREADTH_COVERAGE_TOO_LOW", d["vetoes"])

    def test_identical_delta_rescue_and_45_name_minimum(self):
        for shape, label in (("momentum", "1M_MOMENTUM"), ("tick", "FAST_TICK_BREAKOUT")):
            s = websocket_snapshot(shape=shape) if shape == "tick" else snapshot(shape=shape)
            c = config()
            c["fast_tick_enabled"] = shape == "tick"
            rescued = evaluate_fast(s, c, history())
            self.assertEqual((rescued["setup_type"], rescued["direction"]), (label, 1))
            without = evaluate_fast(s, {**c, "use_delta_breadth": False}, history())
            self.assertIn("COUNTER_BREADTH_VETO", without["vetoes"])
            self.assertEqual(without["direction"], 0)

    def test_expiry_contract_and_time_overlay(self):
        c = config()
        m = dict(efficiency=0.65, separation=0.8)
        o = snapshot()["options"][0]
        o["expiry"] = NOW.date().isoformat()
        self.assertTrue(option_ok(o, NOW, c))
        self.assertFalse(option_ok({**o, "expiry": (NOW.date() + timedelta(days=1)).isoformat()}, NOW, c))
        old = effective_profile(c, "normal", m, o["expiry"], NOW.replace(hour=11, minute=29))
        mid = effective_profile(c, "normal", m, o["expiry"], NOW)
        late = effective_profile(c, "normal", m, o["expiry"], NOW.replace(hour=13))
        self.assertEqual(old["target_delta"], 0.6)
        self.assertEqual(
            (mid["target_delta"], mid["max_hold_minutes"], mid["entry_end_clock"]), (0.68, 25, "13:30")
        )
        self.assertGreater(max(lock for gain, lock in late["step_trail_levels"] if gain == 0.15), 0.09)
        self.assertGreater(mid["target_fraction"], 0.60)
        self.assertIn([0.6, 0.49], mid["step_trail_levels"])

    def test_tick_chase_and_rearming(self):
        with tempfile.TemporaryDirectory() as tmp, patch("fast_practice.evaluate_fast", signal):
            e = QuickPracticeEngine(funded_config(), tmp)
            first = snapshot(shape="tick")
            e.step(first, NOW)
            for n in (1, 2):
                t = NOW + timedelta(seconds=2.5 * n)
                s = snapshot(t, shape="tick")
                for o in s["options"]:
                    o.update(ask=104.0, bid=103.6)
                e.step(s, t)
                self.assertIsNone(e.s["position"])
                self.assertIsNone(e.s["pending"])
            self.assertIsNotNone(e.s["chase_block"])
            p = {"setup": "FAST_TICK_BREAKOUT", "spot": 25000, "ask": 100.0, "direction": -1}
            self.assertTrue(
                e._chased(
                    p, {"ask": 100}, {"setup_type": "FAST_TICK_BREAKOUT", "features": {"spot_live": 24980}}
                )
            )
        with tempfile.TemporaryDirectory() as tmp, patch("fast_practice.evaluate_fast", signal):
            e = QuickPracticeEngine(funded_config(), tmp)
            e.step(first, NOW)
            t = NOW + timedelta(seconds=2.5)
            e.step(snapshot(t), t)
            p = e.s["position"]
            self.assertAlmostEqual(p["stop"] / p["entry"], 0.92)
            self.assertEqual(e.c["breakeven_activation_fraction"], 0.05)

    def test_spike_rupee_risk_and_ultra_itm(self):
        c = funded_config()
        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine(c, tmp)
            s = snapshot()
            o = next(o for o in s["options"] if o["kind"] == "CE")

            def budget(vix):
                s["vix"]["value"] = vix
                e.c = e._select_regime_config(s, NOW, e._bar_metrics(s["bars"]))
                qty, price = e.budget(o)
                return qty, qty * (price - price * (1 - e.c["stop_fraction"]) * (1 - c["slippage_fraction"]))

            qb, rb = budget(18)
            qs, rs = budget(27)
            self.assertEqual((qb, qs), (130, 65))
            self.assertLessEqual(rs, rb)
            e.s["day_start"] = e.s["cash"] = 41500.0
            qb, rb = budget(18)
            qs, rs = budget(27)
            self.assertEqual((qb, qs), (65, 0))
            budget(9.99)
            self.assertTrue(e._entry_option_ok(o, NOW))
            self.assertFalse(e._entry_option_ok({**o, "strike": 26000}, NOW))
            e.c = e._select_regime_config(s, NOW, {**e._bar_metrics(s["bars"]), "atr_ratio": 1.81})
            self.assertEqual(
                (e.c["_regime"], e.c["target_delta"], e.c["stop_fraction"]), ("spike", 0.72, 0.14)
            )
            self.assertEqual(e.budget(o)[0], 0)

    def test_tick_risk_persists_when_momentum_confirms(self):
        def momentum(s, cfg):
            return {**signal(s, cfg), "setup_type": "1M_MOMENTUM"}

        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine(funded_config(), tmp)
            with patch("fast_practice.evaluate_fast", signal):
                e.step(snapshot(), NOW)
            with patch("fast_practice.evaluate_fast", momentum):
                for seconds in (2.5, 5):
                    t = NOW + timedelta(seconds=seconds)
                    e.step(snapshot(t), t)
            p = e.s["position"]
            self.assertEqual(p["setup"], "1M_MOMENTUM")
            self.assertAlmostEqual(p["stop"] / p["entry"], 0.92)
            self.assertEqual(e.c["breakeven_activation_fraction"], 0.05)

    def test_both_stall_guards(self):
        for minutes, side, bid in ((8, -1, 96.4), (11, 1, 97.4)):
            with tempfile.TemporaryDirectory() as tmp:
                e = QuickPracticeEngine(config(), tmp)
                s = snapshot(side=side)
                s["vix"]["value"] = 12.0
                o = next(o for o in s["options"] if o["kind"] == "CE")
                o["bid"] = bid
                e.s["day"] = NOW.date().isoformat()
                ctx = dict(
                    contract=o,
                    time=(NOW - timedelta(minutes=minutes)).isoformat(),
                    stop_fraction=0.075,
                    target_fraction=0.145,
                    regime="low_vix",
                    setup="1M_MOMENTUM",
                    vix=12,
                )
                e._record_entry(ctx, 100.0, 65, 40.0, [])
                e.step(s, NOW)
                self.assertEqual(e.s["trades"][-1]["reason"], "EARLY_STALL_EXIT")

    def test_profit_floor_arms_only_on_realization_latches_and_resets(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine(config(), tmp)
            e.s["day"] = NOW.date().isoformat()
            e._track_daily_floor(52200.0)
            self.assertFalse(e.s["daily_floor_active"])
            e.s["cash"] = 51600.0
            e._track_daily_floor(51600.0)
            self.assertTrue(e.s["daily_floor_active"])
            self.assertEqual(e.s["daily_floor"], 1540.0)
            self.assertEqual(e.budget(snapshot()["options"][0])[0], 0)
            e._track_daily_floor(51530.0)
            e._track_daily_floor(52100.0)
            self.assertTrue(e.s["daily_floor_halted"])
            e.save()
            e = QuickPracticeEngine(config(), tmp)
            t = NOW + timedelta(days=1)
            e.step(snapshot(t), t)
            self.assertFalse(e.s["daily_floor_active"] or e.s["daily_floor_halted"])
            self.assertEqual(e.s["daily_floor"], 0.0)

    def test_house_risk_and_chop_cooldown(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine(funded_config(), tmp)
            e.s["cash"] = 55000.0
            e._track_daily_floor(55000.0)
            self.assertEqual(e.budget(snapshot()["options"][0])[0], 65)
            e.s["trades"] = [{"net_pnl": -1}]
            e._post_close(1, NOW, True)
            self.assertEqual(e.s["chop_cooldown_until"], (NOW + timedelta(minutes=30)).isoformat())


class PortfolioGuards(unittest.TestCase):
    def test_house_entry_requires_directional_breadth_and_protects_marked_floor(self):
        with tempfile.TemporaryDirectory() as tmp:
            c = funded_config()
            e = QuickPracticeEngine(c, tmp)
            s = snapshot()
            e.s.update(day=NOW.date().isoformat(), cash=56000.0, equity=56000.0)
            for i, q in enumerate(s["breadth"]["quotes"]):
                q["day_open"] = q["last"] + (1 if i < 25 else -1)
            e.step(s, NOW)
            self.assertTrue(e.s["daily_floor_active"])
            self.assertIn("HIGH_CONVICTION_REQUIRED", e.s["last_decision"]["vetoes"])
            self.assertIsNone(e.s["pending"])
            e._breadth_history = history()
            t = NOW + timedelta(seconds=2.5)
            s = snapshot(t)
            e.step(s, t)
            t += timedelta(seconds=2.5)
            s = snapshot(t)
            e.step(s, t)
            self.assertEqual(e.s["position"]["quantity"], 65)
            t += timedelta(seconds=2.5)
            s = snapshot(t)
            for o in s["options"]:
                o.update(bid=120.0, ask=120.1)
            e.step(s, t)
            peak = e.s["daily_profit_peak"]
            t += timedelta(seconds=2.5)
            s = snapshot(t)
            for o in s["options"]:
                o.update(bid=81.0, ask=81.1)
            e.step(s, t)
            self.assertTrue(e.s["daily_floor_halted"])
            self.assertEqual(e.s["trades"][-1]["reason"], "DAILY_PROFIT_FLOOR")
            self.assertAlmostEqual(e.s["daily_floor"], 0.7 * peak)

    def test_hard_account_and_clock_exits(self):
        for cash, bid, t, expected in (
            (50000.0, 30.0, NOW, "ACCOUNT_RISK_EXIT"),
            (35000.0, 45.0, NOW, "ACCOUNT_RISK_EXIT"),
            (50000.0, 100.0, NOW.replace(hour=15, minute=15), "SESSION_OR_KILL"),
        ):
            with tempfile.TemporaryDirectory() as tmp:
                c = config()
                e = QuickPracticeEngine(c, tmp)
                s = snapshot(t)
                o = s["options"][0]
                e.s.update(day=t.date().isoformat(), day_start=cash, cash=cash, equity=cash)
                e._record_entry(
                    dict(
                        contract=o,
                        time=(t - timedelta(minutes=1)).isoformat(),
                        stop_fraction=0.1,
                        target_fraction=0.32,
                        regime="normal",
                        vix=16.0,
                        setup="1M_MOMENTUM",
                    ),
                    100.0,
                    65,
                    40.0,
                    [],
                )
                o["bid"] = bid
                e.step(s, t)
                self.assertEqual(e.s["trades"][-1]["reason"], expected)
                if cash == 35000.0:
                    self.assertTrue(e.s["capital_halted"])
                if bid == 30.0:
                    self.assertTrue(e.s["daily_loss_halted"])

    def test_13h_expiry_ladder_tightens_an_existing_position(self):
        with tempfile.TemporaryDirectory() as tmp:
            c = config()
            e = QuickPracticeEngine(c, tmp)
            t = NOW.replace(hour=13, minute=1)
            s = snapshot(t)
            o = s["options"][0]
            o["expiry"] = t.date().isoformat()
            e.s["day"] = t.date().isoformat()
            e._record_entry(
                dict(
                    contract=o,
                    time=(t - timedelta(minutes=8)).isoformat(),
                    stop_fraction=0.1,
                    target_fraction=0.68,
                    regime="normal",
                    vix=16.0,
                    setup="1M_MOMENTUM",
                ),
                100.0,
                65,
                40.0,
                [],
            )
            o["bid"] = 109.0
            e.step(s, t)
            self.assertAlmostEqual(e.s["position"]["stop"], 105.5)
            t += timedelta(minutes=17)
            s = snapshot(t)
            for q in s["options"]:
                q["bid"] = 108.0
            e.step(s, t)
            self.assertEqual(e.s["trades"][-1]["reason"], "MAX_HOLD_EXIT")
