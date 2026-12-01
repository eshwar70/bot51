"""Regressions for the ₹50,000 entry controls and the replay session clock."""

import csv
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

from adaptive import regime_metrics
from core import Blocked
from fast_practice import QuickPracticeEngine, evaluate_fast
from test_adaptive import (
    NOW,
    config,
    history,
    snapshot,
    websocket_snapshot,
)
from winner_51_bot import run_replay


class EntryControls(unittest.TestCase):
    def test_vix_floor_cannot_be_overridden_by_atr_or_a_fallback(self):
        for enabled, vix, expected in (
            (False, 9.99, False),
            (False, 10.499, False),
            (False, 10.5, True),
            (True, 8.99, False),
            (True, 9.99, True),
        ):
            with self.subTest(enabled=enabled, vix=vix), tempfile.TemporaryDirectory() as tmp:
                c = {**config(), "ultra_low_vix_enabled": enabled}
                engine = QuickPracticeEngine(c, tmp)
                s = snapshot()
                s["vix"]["value"] = vix
                m = {**regime_metrics(s["bars"], c["adaptive_routing"]), "atr_ratio": 2.0}
                profile = engine._select_regime_config(s, NOW, m)
                d = evaluate_fast(s, profile, history(), m)
                self.assertEqual(d["direction"], int(expected))
                self.assertEqual("VIX_OUTSIDE_LIMITS" in d["vetoes"], not expected)
                self.assertEqual(profile["_regime"], "spike")

    def test_tick_requires_opt_in_entire_ws_window_and_both_thresholds(self):
        for enabled, spot, tick, dataset, vix, eff, allowed in (
            (False, "ws", "ws", "upstox-fast-1m-v02", 16, 1, False),
            (True, "rest", "ws", "upstox-fast-1m-v02", 16, 1, False),
            (True, "ws", "rest", "upstox-fast-1m-v02", 16, 1, False),
            (True, "ws", None, "upstox-fast-1m-v02", 16, 1, False),
            (True, "ws", "ws", "synthetic-fast-test-only", 16, 1, False),
            (True, "ws", "ws", "upstox-fast-1m-v02", 13.999, 1, False),
            (True, "ws", "ws", "upstox-fast-1m-v02", 14, 0.449999, False),
            (True, "ws", "ws", "upstox-fast-1m-v02", 14, 0.45, True),
        ):
            with self.subTest(enabled=enabled, spot=spot, tick=tick, dataset=dataset, vix=vix, eff=eff):
                s = websocket_snapshot(shape="tick")
                c = {**config(), "fast_tick_enabled": enabled}
                s["source"], s["spot_live"]["source"], s["ticks"][0]["source"] = dataset, spot, tick
                s["vix"]["value"] = vix
                m = {**regime_metrics(s["bars"], c["adaptive_routing"]), "efficiency": eff}
                d = evaluate_fast(s, c, history(), m)
                self.assertEqual(d["confirmations"]["fast_tick_eligible"], allowed)
                self.assertEqual(d["setup_type"] == "FAST_TICK_BREAKOUT", allowed)
                self.assertEqual(d["confirmations"]["ticks_s"], 1)

    def test_pending_tick_loses_eligibility_on_rest_and_momentum_can_rearm(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine({**config(), "fast_tick_enabled": True}, tmp)
            e._breadth_history = history()
            e.step(websocket_snapshot(shape="tick"), NOW)
            self.assertEqual(e.s["pending"]["setup"], "FAST_TICK_BREAKOUT")
            for delay in (2.5, 5):
                when = NOW + timedelta(seconds=delay)
                s = websocket_snapshot(when)
                s["spot_live"]["source"] = "rest"
                for sample in s["ticks"]:
                    sample["source"] = "rest"
                e.step(s, when)
                if delay == 2.5:
                    self.assertIsNone(e.s["position"])
                    self.assertEqual(e.s["pending"]["setup"], "1M_MOMENTUM")
            self.assertEqual(e.s["position"]["setup"], "1M_MOMENTUM")
            self.assertFalse(e.s["position"]["tick_risk"])


class SpikeSizing(unittest.TestCase):
    def test_confirmation_rechecks_rolling_breadth_before_sizing(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine(config(), tmp)
            e._breadth_history = history()
            for delay in (0, 2.5):
                t = NOW + timedelta(seconds=delay)
                s = snapshot(t, premium=75.0)
                s["vix"]["value"] = 28
                for q in s["breadth"]["quotes"]:
                    q["day_open"] = q["last"] - 1
                if delay:
                    e._breadth_history.clear()
                e.step(s, t)
                self.assertEqual(e.s["last_decision"]["confirmations"]["spike_runner"], delay == 0)
            self.assertEqual(e.s["position"]["quantity"], 65)

    def test_opt_in_tick_in_high_vix_keeps_the_wider_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine({**config(), "fast_tick_enabled": True}, tmp)
            e._breadth_history = history()
            for delay in (0, 2.5, 5):
                t = NOW + timedelta(seconds=delay)
                s = websocket_snapshot(t, shape="tick", premium=75.0)
                s["vix"]["value"] = 28
                e.step(s, t)
            p = e.s["position"]
            self.assertEqual((p["setup"], p["quantity"]), ("FAST_TICK_BREAKOUT", 130))
            self.assertAlmostEqual(p["stop"] / p["entry"], 0.86)
            self.assertEqual(e.c["breakeven_activation_fraction"], 0.05)

    def test_both_directions_size_on_current_rolling_breadth_and_net_risk(self):
        for side, vix, rolling, eff, streak, cap, cash, lots, confirmed in (
            (1, 28, True, 0.45, 0, 2500, 50000, 2, True),
            (-1, 35, True, 0.45, 0, 2500, 50000, 2, True),
            (1, 28, False, 0.70, 0, 2500, 50000, 1, False),
            (1, 28, True, 0.449999, 0, 2500, 50000, 1, False),
            (1, 16, True, 0.70, 0, 2500, 50000, 1, False),
            (1, 28, True, 0.70, 1, 2500, 50000, 1, True),
            (1, 28, True, 0.70, 0, 1200, 50000, 1, True),
            (1, 28, True, 0.70, 0, 2500, 40500, 1, True),
        ):
            with (
                self.subTest(side=side, vix=vix, rolling=rolling, eff=eff, streak=streak, cap=cap, cash=cash),
                tempfile.TemporaryDirectory() as tmp,
            ):
                c = {**config(), "planned_risk": cap}
                e = QuickPracticeEngine(c, tmp)
                if rolling:
                    e._breadth_history = history()
                m = {
                    **regime_metrics(snapshot(side=side)["bars"], c["adaptive_routing"]),
                    "efficiency": eff,
                    "atr_ratio": 2.0,
                }
                with patch.object(e, "_bar_metrics", return_value=m):
                    for delay in (0, 2.5):
                        t = NOW + timedelta(seconds=delay)
                        s = snapshot(t, side=side, premium=75.0)
                        s["vix"]["value"] = vix
                        for q in s["breadth"]["quotes"]:
                            q["day_open"] = q["last"] - side
                        if delay:
                            e.s.update(loss_streak=streak, cash=cash, day_start=cash)
                        e.step(s, t)
                p = e.s["position"]
                self.assertEqual(p["quantity"], lots * 65)
                self.assertEqual(e.s["last_decision"]["confirmations"]["spike_runner"], confirmed)
                self.assertAlmostEqual(p["stop"] / p["entry"], 0.86)
                self.assertAlmostEqual(p["target"] / p["entry"], 1.68 if confirmed else 1.32)
                risk = (p["entry"] - p["stop"] * (1 - c["slippage_fraction"])) * p["quantity"] + 2 * c[
                    "fee_per_side"
                ]
                self.assertLessEqual(risk, cap)
                stressed_loss = p["quantity"] * p["entry"] * max(0.22, 1.5 * e.c["stop_fraction"])
                self.assertLessEqual(stressed_loss + 2 * c["fee_per_side"], cap)
                if vix > 20.5:
                    self.assertIn([0.60, 0.49], e.c["step_trail_levels"])


class SessionSquareOff(unittest.TestCase):
    def test_flat_terminal_frame_clears_the_unfilled_proposal(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = QuickPracticeEngine(config(), tmp, replay=True)
            e._breadth_history = history()
            e.step(snapshot(), session_end=True)
            self.assertEqual(e.s["last_decision"]["direction"], 1)
            self.assertIsNone(e.s["pending"])
            self.assertEqual(e.s["trades"], [])

    def test_recorded_clock_and_fresh_full_depth_at_boundary(self):
        for hour, minute, reason in ((15, 15, "FORCE_EXIT_CLOCK"), (11, 31, "REPLAY_SESSION_END")):
            with self.subTest(hour=hour), tempfile.TemporaryDirectory() as tmp:
                e = QuickPracticeEngine(config(), tmp, replay=True)
                t = NOW.replace(hour=hour, minute=minute, second=0)
                s = snapshot(t)
                o = s["options"][0]
                e.s.update(day=t.date().isoformat(), day_start=50000.0)
                ctx = dict(
                    contract=o,
                    time=(t - timedelta(minutes=1)).isoformat(),
                    stop_fraction=0.1,
                    target_fraction=0.32,
                    regime="normal",
                    setup="1M_MOMENTUM",
                    vix=16.0,
                )
                e._record_entry(ctx, 100.0, 130, 40.0, [])
                for ts, depth in ((t - timedelta(seconds=31), 650), (t, 65)):
                    q = {**o, "quote_time": ts.isoformat(), "bid_qty": depth}
                    with self.assertRaises(Blocked):
                        e.step({**s, "options": [q, *s["options"][1:]]}, session_end=True)
                    self.assertEqual(e.s["position"]["quantity"], 130)
                    self.assertEqual(e.s["trades"], [])
                e.step(s, NOW + timedelta(days=90), session_end=True)
                trade = e.s["trades"][0]
                self.assertEqual((trade["reason"], trade["exited"]), (reason, t.isoformat()))
                self.assertAlmostEqual(trade["exit"], o["bid"] * 0.998)
                self.assertEqual(trade["charges"], 80.0)
                self.assertIsNone(e.s["position"])
                self.assertIsNone(e.s["pending"])

    def test_native_replay_flushes_date_change_and_eof_at_each_days_own_bid(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            frames = []
            for day in (0, 1):
                for delay in (0, 2.5):
                    s = snapshot(NOW + timedelta(days=day, seconds=delay))
                    for q in s["breadth"]["quotes"]:
                        q["day_open"] = q["last"] - 1
                    for o in s["options"]:
                        o.update(bid=99.6 + day * 10, ask=100.0 + day * 10)
                    frames.append(s)
            tape = base / "tape.jsonl"
            tape.write_text("".join(json.dumps(s) + "\n" for s in frames))
            with redirect_stdout(io.StringIO()):
                run_replay(config(), base / "run", str(tape))
            with (base / "run" / "trades.csv").open() as f:
                trades = list(csv.DictReader(f))
            self.assertEqual(len(trades), 2)
            for frame, trade in zip(frames[1::2], trades):
                self.assertEqual(trade["reason"], "REPLAY_SESSION_END")
                self.assertEqual(trade["entered"], frame["timestamp"])
                self.assertEqual(trade["exited"], frame["timestamp"])
                self.assertAlmostEqual(float(trade["exit"]), frame["options"][0]["bid"] * 0.998)
            state = json.loads((base / "run" / "practice_state.json").read_text())
            self.assertIsNone(state["position"])
            self.assertIsNone(state["pending"])
            self.assertEqual([r["snapshots"] for r in state["daily"].values()], [2, 2])
