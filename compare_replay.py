"""Score native replay wallets on a shared tape, optionally including the Phase 4 reference."""

import argparse
import csv
import gzip
import hashlib
import json
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from adaptive import profile_name, regime_metrics
from core import stamp
from fast_practice import load_fast_config


def D(value):
    return Decimal(str(value))


SETUPS = ("1M_MOMENTUM", "FAST_TICK_BREAKOUT", "MORNING_TWAP_BRK", "G_FLAG_BRK")
REGIMES = ("ultra_low", "low_vix", "normal", "chop", "spike")


def jsonl(path):
    with path.open(encoding="utf8") as f:
        yield from map(json.loads, f)


def read_csv(path):
    with path.open(encoding="utf8", newline="") as f:
        return list(csv.DictReader(f))


def summary(values):
    win = [v for v in values if v > 0]
    loss = [v for v in values if v < 0]
    n = len(values)
    pf = float(round(sum(win) / -sum(loss), 6)) if loss else ("Infinity" if win else None)
    return dict(
        trades=n,
        wins=len(win),
        losses=len(loss),
        net_inr=float(round(sum(values), 2)),
        win_rate_pct=round(100 * len(win) / n, 4) if n else None,
        profit_factor=pf,
        expectancy_inr=float(round(sum(values) / n, 2)) if n else None,
    )


class Marks:
    def __init__(self):
        self.closed = self.peak = self.dd = Decimal(0)
        self.rows = []

    def observe(self, net, exited):
        value = self.closed + net
        self.peak = max(self.peak, value)
        self.dd = max(self.dd, self.peak - value)
        if exited:
            self.closed = value
            self.rows.append(net)

    def report(self):
        return {**summary(self.rows), "marked_drawdown_inr": float(round(self.dd, 2))}


class Replay:
    def __init__(self, folder):
        self.folder = folder
        trades = read_csv(folder / "trades.csv")
        self.trades = {t["entered"]: t for t in trades}
        self.entries = {e["time"]: e for e in jsonl(folder / "audit.jsonl") if e["event"] == "PAPER_ENTRY"}
        if self.entries.keys() != self.trades.keys() or len(trades) != len(self.trades):
            raise ValueError("Benchmark expects one closed position for every verified entry")
        self.active = None
        self.curves = defaultdict(Marks)
        self.ledger = []
        self.cfg = json.loads((folder / "effective_config.json").read_text())
        self.fee = D(self.cfg["fee_per_side"])
        self.slip = D(self.cfg["slippage_fraction"])
        self.sources = set()
        self.sessions = set()
        self.slippage_cost = Decimal(0)

    def step(self, snap, classifier):
        ts = snap["timestamp"]
        self.sources.add(snap["source"])
        self.sessions.add(ts[:10])
        if ts in self.entries:
            t = self.trades[ts]
            e = self.entries[ts]
            if self.active or e["key"] != t["key"]:
                raise ValueError("Unmatched entry")
            regime = classifier(snap)
            vix = snap["vix"]["value"]
            setup = e["setup"]
            if t.get("regime") and (t["regime"] != regime or float(t["entry_vix"]) != vix):
                raise ValueError("Router reconstruction disagrees with the native entry")
            tags = [
                ("overall", "all"),
                ("setup", setup),
                ("regime", regime),
                ("setup_regime", setup + " / " + regime),
                ("entry_vix", str(vix)),
                ("session", ts[:10]),
                (
                    "exit_basis",
                    "tape boundary"
                    if t["reason"] in ("REPLAY_TAPE_END", "REPLAY_SESSION_END")
                    else "strategy exit",
                ),
            ]
            q = next(o for o in snap["options"] if o["key"] == t["key"])
            paid = D(q["ask"]) * (1 + self.slip)
            self.slippage_cost += (paid - D(q["ask"])) * int(t["quantity"])
            if abs(paid - D(t["entry"])) > D("0.000001"):
                raise ValueError("Entry slippage mismatch")
            self.active = (t, paid, tags, setup, regime, vix)
        if not self.active:
            return
        t, paid, tags, setup, regime, vix = self.active
        q = next(o for o in snap["options"] if o["key"] == t["key"])
        proceeds = D(q["bid"]) * (1 - self.slip)
        net = (proceeds - paid) * int(t["quantity"]) - 2 * self.fee
        exited = ts == t["exited"]
        for tag in tags:
            self.curves[tag].observe(net, exited)
        if exited:
            self.slippage_cost += (D(q["bid"]) - proceeds) * int(t["quantity"])
            if (
                abs(net - D(t["net_pnl"])) > D(".005001")
                or abs(proceeds - D(t["exit"])) > D(".000001")
                or D(t["charges"]) != 2 * self.fee
            ):
                raise ValueError("Exit reconciliation mismatch")
            self.ledger.append(
                dict(
                    entered=t["entered"],
                    exited=ts,
                    setup=setup,
                    regime=regime,
                    entry_vix=vix,
                    qty=int(t["quantity"]),
                    reason=t["reason"],
                    exact_net_inr=float(net),
                )
            )
            self.active = None

    def report(self):
        if self.active or len(self.ledger) != len(self.trades):
            raise ValueError("Unmatched closing mark")
        overall = self.curves["overall", "all"].report()
        native = json.loads((self.folder / "summary.json").read_text())
        if (
            overall["net_inr"] != native["net_pnl"]
            or overall["marked_drawdown_inr"] != native["max_drawdown"]
        ):
            raise ValueError("Marked P&L or drawdown differs from native replay")

        def group(dim, keys):
            return {k: self.curves[dim, k].report() for k in keys}

        return dict(
            overall=overall,
            by_setup=group("setup", SETUPS),
            by_entry_regime=group("regime", REGIMES),
            by_session=group("session", sorted(self.sessions)),
            by_exact_vix=group("entry_vix", sorted({str(t["entry_vix"]) for t in self.ledger}, key=float)),
            by_setup_and_regime=group("setup_regime", [s + " / " + r for s in SETUPS for r in REGIMES]),
            by_exit_basis=group("exit_basis", ("strategy exit", "tape boundary")),
            ledger=self.ledger,
            fee_per_side_inr=float(self.fee),
            slippage_fraction_per_side=float(self.slip),
            fees_inr=float(self.fee * 2 * len(self.ledger)),
            slippage_cost_inr=float(round(self.slippage_cost, 2)),
            observed_days=native["observed_days"],
            source=sorted(self.sources),
        )


def archives(root, cfg):
    sessions = []
    all_pnl = []
    setup_pnl = defaultdict(list)
    for audit in sorted(root.glob("*/audit.jsonl")):
        meta = json.loads(audit.with_name("summary.json").read_text())
        if meta["initial_wallet"] != 50000 or meta["source"] != "upstox-fast-1m-v02":
            continue
        rows = list(jsonl(audit))
        trades = read_csv(audit.with_name("trades.csv"))
        decisions = [r for r in rows if r["event"] == "FAST_DECISION"]
        entries = {(r["time"], r["key"]): r for r in rows if r["event"] == "PAPER_ENTRY"}
        consideration = 0
        morning_window = 0
        day = []
        hit = None
        for row in decisions:
            d = row["report"]
            clock = stamp(row["time"]).strftime("%H:%M")
            if (
                d["setup_type"] not in SETUPS[:2]
                or not d["proposed_direction"]
                or d["direction"]
                or not d["vetoes"]
            ):
                continue
            if not cfg["entry_start_clock"] <= clock < cfg["entry_end_clock"]:
                continue
            if any(
                v.startswith(("BREADTH_", "VIX_", "EVENT_BLACKOUT", "INVALID_ENTRY", "INTRADAY_1M_BAR_GAP"))
                for v in d["vetoes"]
            ):
                continue
            consideration += 1
            morning_window += int(cfg["morning_brk_start"] <= clock < cfg["morning_brk_end"])
        for t in trades:
            entry = entries[(t["entered"], t["key"])]
            net = D(t["net_pnl"])
            day.append(net)
            setup_pnl[entry["setup"]].append(net)
            recomputed = (D(t["exit"]) - D(t["entry"])) * int(t["quantity"]) - D(t["charges"])
            if abs(recomputed - net) > D(".005001"):
                raise ValueError("Archived fill reconciliation mismatch")
            if hit is None and sum(day) >= D(cfg["profit_floor"]["activation_inr"]):
                hit = t["exited"]
        all_pnl.extend(day)
        sessions.append(
            dict(
                session=audit.parent.name,
                before={
                    **summary(day),
                    "reported_day_net_inr": meta["net_pnl"],
                    "marked_drawdown_inr": meta["max_drawdown"],
                },
                after=None,
                decision_records=len(decisions),
                vetoed_primary_records_reaching_fallback_evaluation=consideration,
                of_those_in_morning_window=morning_window,
                first_floor_activation_on_recorded_closes=hit,
            )
        )
    return dict(
        sessions=sessions,
        before={**summary(all_pnl), "marked_drawdown_inr": None},
        before_by_setup={s: summary(setup_pnl[s]) for s in SETUPS},
        after=None,
        worst_reported_single_session_dd_inr=max(x["before"]["marked_drawdown_inr"] for x in sessions),
        explanation="Independent paper wallets. Archived decision records and fills omit raw books, bars, rolling maps and entry VIX. Fallback counts identify records eligible for re-evaluation. Actual new signals, fills and historical after metrics are unidentified.",
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for arg in ("before", "after", "tape", "out"):
        ap.add_argument("--" + arg, type=Path, required=True)
    ap.add_argument("--archives", type=Path, default=Path(__file__).resolve().parent / "results")
    ap.add_argument("--baseline-revision", default="f95d133")
    ap.add_argument("--after-revision", help="Git revision used to produce the upgraded run")
    ap.add_argument("--phase4", type=Path, help="Native dd050ce replay folder for a three-way comparison")
    args = ap.parse_args()
    cfg = load_fast_config(Path(__file__).resolve().parent / "config_fast_practice_50k.json")

    def classify(s):
        return profile_name(cfg, s["vix"]["value"], regime_metrics(s["bars"], cfg["adaptive_routing"]))

    runs = {"before": Replay(args.before)}
    if args.phase4:
        runs["phase4"] = Replay(args.phase4)
    runs["after"] = Replay(args.after)
    n = 0
    days = set()
    digest = hashlib.sha256()
    opener = gzip.open if args.tape.suffix == ".gz" else open
    with opener(args.tape, "rb") as f:
        for line in f:
            digest.update(line)
            if not line.strip():
                continue
            s = json.loads(line)
            days.add(s["timestamp"][:10])
            n += 1
            for run in runs.values():
                run.step(s, classify)
    result = dict(
        tape_sha256=digest.hexdigest(),
        snapshots=n,
        sessions=len(days),
        baseline=args.baseline_revision,
        after_revision=args.after_revision,
        convention="Open positions at a recording boundary use that session's last executable bid. Boundary exits are reported separately. All versions use the same causal five-regime classifier at entry.",
        **{name: run.report() for name, run in runs.items()},
        archives=archives(args.archives, cfg),
    )
    if args.phase4:
        result["phase4_revision"] = "dd050ce"
    args.out.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n", encoding="utf8")
    print(json.dumps({k: result[k]["overall"] for k in runs}, indent=2))


if __name__ == "__main__":
    main()
