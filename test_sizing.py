"""Whole-lot production sizing on the same buffered capital and daily-risk budgets as Live."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from core import Blocked, PaperEngine, STOP_RISK_DEFAULTS, entry_risk_budgets
from fast_practice import QuickPracticeEngine, load_fast_config
from test_adaptive import HERE, config


class ProductionSizing(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.c = config()

    def test_target_premiums_and_two_lot_boundary_after_slippage(self):
        cases = [(80, 130), (84.40, 130), (84.45, 65), (90, 65), (100, 65), (130, 65), (150, 65), (175, 0)]
        for engine in (QuickPracticeEngine, PaperEngine):
            account = engine(self.c, self.folder / engine.__name__)
            for ask, expected in cases:
                with self.subTest(engine=engine.__name__, ask=ask):
                    qty, entry = account.budget({"lot": 65, "ask": ask})
                    self.assertEqual(qty, expected)
                    self.assertAlmostEqual(entry, ask * 1.002)
                    self.assertLessEqual(qty * entry + 80, 18000)
                    self.assertLessEqual(qty * entry * .22 + 80, 2500)

    def test_exact_full_premium_outlay_boundary_includes_both_fees(self):
        account = QuickPracticeEngine({**self.c, "dynamic_risk_scaling": False}, self.folder)
        for equity, expected in ((42500.80, 130), (42500.79, 65), (37290.40, 65), (37290.39, 0)):
            with self.subTest(equity=equity):
                account.s.update(cash=equity, day_start=equity)
                self.assertEqual(account.budget({"lot": 65, "ask": 80})[0], expected)

    def test_daily_loss_remaining_is_consumed_by_stressed_loss_and_fees(self):
        account = QuickPracticeEngine(self.c, self.folder)
        account.s.update(day_start=50000.0, cash=47000.0)
        self.assertEqual(entry_risk_budgets(self.c, account.s, 47000), (15000, 1000))
        self.assertEqual(account.budget({"lot": 65, "ask": 50})[0], 65)
        self.assertEqual(account.budget({"lot": 65, "ask": 100})[0], 0)
        for equity in (46000.0, 45900.0):
            account.s["cash"] = equity
            self.assertEqual(account.budget({"lot": 65, "ask": 1})[0], 0)

    def test_wider_active_stop_and_stricter_profile_risk_at_one_paisa(self):
        account = QuickPracticeEngine(self.c, self.folder)
        account.c = {**self.c, "stop_fraction": .20, "planned_risk": 2033.90}
        # 65 * 100.20 * (1.5 * 0.20) + 80 = 2033.90 exactly.
        self.assertEqual(account.budget({"lot": 65, "ask": 100})[0], 65)
        account.c["planned_risk"] = 2033.89
        self.assertEqual(account.budget({"lot": 65, "ask": 100})[0], 0)

    def test_profits_and_larger_profile_cannot_expand_account_risk(self):
        account = QuickPracticeEngine(self.c, self.folder)
        account.s.update(cash=65000.0, day_start=65000.0)
        account.c = {**self.c, "planned_risk": 5000}
        self.assertEqual(account.effective_risk_limits()[:2], (2500, 4000))
        self.assertEqual(account.budget({"lot": 65, "ask": 100})[0], 65)
        self.assertEqual(entry_risk_budgets(self.c, account.s, 65000, premium_fraction=.42), (27300, 2500))
        self.assertEqual(entry_risk_budgets(self.c, account.s, 65000, premium_fraction=.8), (29250, 2500))

    def test_trailing_floor_caps_stressed_loss_to_remaining_profit(self):
        account = QuickPracticeEngine(self.c, self.folder)
        account.s.update(day_start=50000.0, cash=55000.0, daily_floor_active=True, daily_floor=3500.0)
        self.assertEqual(entry_risk_budgets(self.c, account.s, 55000)[1], 1500)
        self.assertEqual(account.budget({"lot": 65, "ask": 100})[0], 0)
        self.assertEqual(account.budget({"lot": 65, "ask": 95})[0], 65)

    def test_config_aliases_default_to_identical_stress_and_cannot_weaken_it(self):
        self.assertEqual(self.c, load_fast_config(HERE / "config_50k.json"))
        raw = json.loads((HERE / "config_50k.json").read_text())
        path = self.folder / "config.json"
        for key, minimum in STOP_RISK_DEFAULTS.items():
            self.assertEqual(raw[key], minimum)
            raw.pop(key)
        path.write_text(json.dumps(raw))
        self.assertEqual(load_fast_config(path), self.c)
        for key, value in (("stop_risk_min_fraction", .21), ("stop_risk_min_fraction", True),
                           ("stop_risk_gap_multiplier", 1.49), ("stop_risk_min_fraction", 1.01)):
            with self.subTest(key=key, value=value):
                path.write_text(json.dumps({**raw, key: value}))
                with self.assertRaises(Blocked):
                    load_fast_config(path)
        raw["low_vix_regime"]["stop_risk_min_fraction"] = .10
        path.write_text(json.dumps(raw))
        with self.assertRaises(Blocked):
            load_fast_config(path)

    def test_pre_upgrade_wallet_resumes_with_identity_and_pending_state(self):
        account = QuickPracticeEngine(self.c, self.folder)
        legacy = {k: v for k, v in self.c.items() if k not in STOP_RISK_DEFAULTS}
        saved_hash = hashlib.sha256(json.dumps(legacy, sort_keys=True).encode()).hexdigest()
        account.s.update(config_hash=saved_hash, cash=49000.0, pending={"key": "NSE_FO|101"})
        account.save()
        reopened = QuickPracticeEngine(self.c, self.folder)
        self.assertEqual(reopened.s, account.s)
        with self.assertRaisesRegex(Blocked, "Configuration differs"):
            QuickPracticeEngine({**self.c, "stop_risk_gap_multiplier": 2.0}, self.folder)
