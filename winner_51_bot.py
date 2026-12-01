#!/usr/bin/env python3
"""Winner of 51 Nifty options runner. Practice by default, explicit opt-in for live orders."""
from __future__ import annotations

import argparse
import copy
from datetime import datetime
import getpass
import gzip
import json
import os
from pathlib import Path
import signal
import sys
import time
import zoneinfo
from concurrent.futures import Future, wait
import threading

IST = zoneinfo.ZoneInfo("Asia/Kolkata")

# ANSI Color Codes
RESET = "\033[0m"
BOLD = "\033[1m"
DIM = "\033[2m"
RED = "\033[91m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
MAGENTA = "\033[95m"
CYAN = "\033[96m"
WHITE = "\033[97m"

BG_GREEN = "\033[42;30m"
BG_RED = "\033[41;37m"
BG_YELLOW = "\033[43;30m"
BG_BLUE = "\033[44;37m"
BG_CYAN = "\033[46;30m"

DIR_PATH = Path(__file__).resolve().parent
MEMBERSHIP_PATH = DIR_PATH / "nifty_membership.json"

# Import local modules
from core import Blocked, atomic, emit, finite, stamp
from market import setup_membership
from live_broker import LiveUpstoxBroker, PendingExecution, ReconciliationError
from streaming import UpstoxStreams
from fast_practice import FastUpstox, QuickPracticeEngine, load_fast_config

running = True


def handle_sigint(signum, frame):
    global running
    print(f"\n{YELLOW}⚠️ Signal {signum} received. Stopping cleanly...{RESET}", flush=True)
    running = False


signal.signal(signal.SIGINT, handle_sigint)
signal.signal(signal.SIGTERM, handle_sigint)


def ensure_token() -> str:
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token:
        if not sys.stdin.isatty():
            raise Blocked("UPSTOX_ACCESS_TOKEN environment variable is missing.")
        token = getpass.getpass("Enter Upstox access token (hidden): ").strip()
        if not token:
            raise Blocked("No access token provided.")
        os.environ["UPSTOX_ACCESS_TOKEN"] = token
    return token


def print_banner(c: dict, folder: Path, mode="practice"):
    print(f"{BOLD}{BG_CYAN}                                                                                {RESET}")
    print(f"{BOLD}{BG_CYAN}  🏆 WINNER OF 51 — CHENNAI_WIDERUNNER_32 [g] ({mode.upper()} MODE)                  {RESET}")
    print(f"{BOLD}{BG_CYAN}                                                                                {RESET}")
    print(f"Strategy: {CYAN}{BOLD}Chennai_WideRunner_32 [g]{RESET} (A19 [g] Champion)")
    print(f"Initial Wallet: {GREEN}₹{c['initial_wallet']:,.2f}{RESET} | Capital Floor: {RED}₹{c['capital_floor']:,.2f}{RESET}")
    print(f"Max Trades/Day: {c.get('max_trades_day', 4)} | Max Lots: {c.get('max_lots', 2)} | Poll Cadence: {c.get('poll_seconds', 2.5)}s")
    print(f"Output Directory: {folder}")
    print(f"Stop Control: Touch {folder / 'STOP'} or Ctrl+C to terminate cleanly\n", flush=True)


def shutdown_reason(c, folder, now, engine=None):
    if now.strftime("%H:%M") >= c["force_exit_clock"]:
        return "FORCE_EXIT_CLOCK"
    if engine:
        s = engine.s
        if s.get("position") and stamp(s["position"]["entered"]).date() != now.date():
            return "SESSION_OR_KILL"
        if s.get("capital_halted") or (s.get("day") == now.date().isoformat() and s.get("daily_loss_halted")):
            return "ACCOUNT_RISK_EXIT"
        if s.get("day") == now.date().isoformat() and s.get("daily_floor_halted"):
            return "DAILY_PROFIT_FLOOR"
        if s.get("shutdown_day") == now.date().isoformat():
            return s.get("shutdown_reason")
    if not running or (folder / "STOP").exists():
        return "SESSION_OR_KILL"
    return None


def drain_live(c, folder, engine, reason):
    engine.latch_shutdown(datetime.now(IST), reason)
    now = datetime.now(IST)
    escalation = now.replace(hour=15, minute=24, second=0, microsecond=0)

    session_close = now.replace(hour=15, minute=30, second=0, microsecond=0)
    status_interval = min(0.25, c["execution"]["status_poll_seconds"])
    last_alert, next_alert = None, 0.0
    deadline_reported = threading.Event()

    def deadline_alert():
        broker = engine.broker
        unresolved = (
            not broker.flat_verified
            or engine.s["position"]
            or broker.path.exists()
            or broker.exit_path.exists()
        )
        if unresolved and not deadline_reported.is_set():
            deadline_reported.set()
            broker.alert(
                "Flatness unconfirmed at the 15:24 IST escalation for broker square-off at 15:25 IST."
            )

    timer = threading.Timer(max(0.0, (escalation - now).total_seconds()), deadline_alert)
    timer.daemon = True
    timer.start()
    try:
        while True:
            now = datetime.now(IST)
            if now >= escalation:
                deadline_alert()
            reason = shutdown_reason(c, folder, now, engine) or reason
            engine.latch_shutdown(now, reason)
            try:
                engine.priority_square_off(now, reason, session_close=session_close)
                engine.reports()
                return
            except Blocked as exc:
                message = f"{reason}: {exc}; verify working orders and net exposure"
                if message != last_alert or time.monotonic() >= next_alert:
                    engine.broker.alert(message)
                    last_alert, next_alert = message, time.monotonic() + 10
                # Risk and order status have their own cadence, independent of market-data polling.
                time.sleep(status_interval)
    finally:
        timer.cancel()


def run_live(c: dict, folder: Path, mode="practice", constituents_csv=None):
    token = ensure_token()
    folder.mkdir(parents=True, exist_ok=True)
    live = mode == "live"
    broker = LiveUpstoxBroker(c, folder, token) if live else None
    streams = None
    try:
        if broker:
            broker.entry_allowed = lambda: shutdown_reason(c, folder, datetime.now(IST)) is None
            broker.start()
        engine = QuickPracticeEngine(c, folder, broker)
        if live:
            broker.entry_allowed = lambda: shutdown_reason(c, folder, datetime.now(IST), engine) is None
            reason = shutdown_reason(c, folder, datetime.now(IST), engine)
            if reason:
                return drain_live(c, folder, engine, reason)
            try:
                engine.sync_live(force=True)
            except PendingExecution:
                # The risk loop continues recovery and can preempt it at the cutoff.
                pass
        membership = MEMBERSHIP_PATH
        today = datetime.now(IST).date()
        for candidate in (folder / "membership.json", MEMBERSHIP_PATH):
            if (
                candidate.exists()
                and stamp(json.loads(candidate.read_text())["membership_as_of"]).date() == today
            ):
                membership = candidate
                break
        else:
            membership = folder / "membership.json"
            setup_membership(membership, constituents_csv)
        settings = c.get("streaming")
        if settings and (settings["enabled"] or live):
            streams = UpstoxStreams(settings, c["tick_window_seconds"])
            try:
                streams.start(token, live=live, market_enabled=settings["enabled"])
            except ImportError:
                if live:
                    raise Blocked("Install requirements.txt for live portfolio streaming") from None
                streams = None
                print("Upstox SDK unavailable. Using REST market quotes.", flush=True)
        engine.streams = streams if live else None
        if engine.streams:
            engine.streams.watch_position((engine.s["position"] or {}).get("key"))
        api = FastUpstox(membership, config=c, stream=streams)
        atomic(folder / "effective_config.json", c)
        print_banner(c, folder, mode)
        return _run_session(c, folder, api, engine, streams)
    finally:
        if streams:
            streams.close()
        if broker:
            broker.close()


def snapshot_task(api, pinned):
    future = Future()

    def collect():
        try:
            future.set_result(api.snapshot(pinned_keys=pinned))
        except Exception as exc:
            future.set_exception(exc)

    # Only the data worker touches snapshot caches. Broker and wallet remain single-writer.
    threading.Thread(target=collect, daemon=True, name="winner51-market-data").start()
    return future


def _run_session(c, folder, api, engine, streams):
    global running
    live = engine.live
    if live:
        engine.broker.entry_allowed = lambda: shutdown_reason(c, folder, datetime.now(IST), engine) is None

    def poll_delay(seconds):
        if not live:
            return seconds
        now = datetime.now(IST)
        if shutdown_reason(c, folder, now, engine):
            return 0.0
        h, m = map(int, c["force_exit_clock"].split(":"))
        cutoff = now.replace(hour=h, minute=m, second=0, microsecond=0)
        if (engine.s.get("position") or {}).get("exit_pending_reason"):
            seconds = min(seconds, c["execution"]["status_poll_seconds"])
        return min(seconds, max(0.0, (cutoff - now).total_seconds()))

    # Pre-market wait loop
    print(f"{YELLOW}⏳ Checking NSE market status...{RESET}", flush=True)
    while running or live:
        if live:
            reason = shutdown_reason(c, folder, datetime.now(IST), engine)
            if reason:
                return drain_live(c, folder, engine, reason)
        if not live and (folder / "STOP").exists() and not engine.s["position"]:
            print(f"{YELLOW}STOP file detected. Exiting.{RESET}")
            return
        now_dt = datetime.now(IST)
        if live and (engine.s["position"] or engine.broker.path.exists()):
            break
        if not live and now_dt.strftime("%H:%M") >= "15:30":
            engine.reports()
            return
        try:
            st = api.get("/v2/market/status/NSE").get("status")
            if st == "NORMAL_OPEN":
                print(
                    f"\n{BG_GREEN}{BOLD} 🟢 NSE MARKET IS NORMAL_OPEN! ({now_dt.strftime('%H:%M:%S')} IST) — STARTING {('LIVE' if live else 'PRACTICE')} TRADING! {RESET}\n",
                    flush=True,
                )
                break
            else:
                if now_dt.second % 15 == 0:
                    print(
                        f"[{now_dt.strftime('%H:%M:%S')} IST] ⏳ Market Status: {YELLOW}{st}{RESET} | Awaiting NORMAL_OPEN (09:15:00 IST)...",
                        flush=True,
                    )
        except Exception as e:
            print(f"[{now_dt.strftime('%H:%M:%S')} IST] ⚠️ Market check retry: {e}", flush=True)
        time.sleep(poll_delay(4.0))

    if not live and not running:
        return

    poll_sec = float(c.get("poll_seconds", 2.5))
    prev_pos = copy.deepcopy(engine.s.get("position"))
    prev_trades_len = len(engine.s.get("trades", []))
    prev_stop = prev_pos.get("stop") if prev_pos else None
    last_scoreboard_time = 0.0
    last_heartbeat_time = 0.0
    snapshot_future = None

    print(f"{GREEN}✓ Live market stream active. Evaluation running every {poll_sec}s...{RESET}\n", flush=True)

    while running or live:
        if live:
            reason = shutdown_reason(c, folder, datetime.now(IST), engine)
            if reason:
                return drain_live(c, folder, engine, reason)
            try:
                engine.sync_live(force=streams is None or streams.needs_reconciliation())
            except PendingExecution as exc:
                reason = shutdown_reason(c, folder, datetime.now(IST), engine)
                if reason:
                    return drain_live(c, folder, engine, reason)
                print(str(exc), flush=True)
                if engine.s.get("position"):
                    try:
                        engine.protect_live_on_data_gap(datetime.now(IST))
                    except ReconciliationError:
                        raise
                    except Blocked as error:
                        engine.broker.alert(f"Pending execution, awaiting executable risk mark: {error}")
                time.sleep(poll_delay(poll_sec))
                continue
        if not live and ((folder / "STOP").exists() or not running) and not engine.s.get("position"):
            print(f"\n{YELLOW}STOP file detected and no open position. Clean shutdown.{RESET}")
            break

        now_dt = datetime.now(IST)
        now_str = now_dt.strftime("%H:%M:%S")

        if not live and now_str >= "15:30:00":
            print(f"\n{BG_RED}{BOLD} 🏁 15:30:00 IST REACHED — MARKET CLOSED. FINALIZING SESSION. {RESET}\n")
            break

        if live:
            reason = shutdown_reason(c, folder, now_dt, engine)
            if reason:
                return drain_live(c, folder, engine, reason)
        pinned = {x["key"] for x in (engine.s.get("position"), engine.s.get("pending")) if x}

        try:
            if live:
                if snapshot_future is None:
                    snapshot_future = snapshot_task(api, pinned)
                done, _ = wait([snapshot_future], timeout=poll_delay(poll_sec))
                if not done:
                    reason = shutdown_reason(c, folder, datetime.now(IST), engine)
                    if reason:
                        return drain_live(c, folder, engine, reason)
                    if engine.s["position"]:
                        engine.protect_live_on_data_gap(datetime.now(IST))
                    continue
                completed, snapshot_future = snapshot_future, None
                snap = completed.result()
            else:
                snap = api.snapshot(pinned_keys=pinned)
            now = datetime.now(IST)
            if live:
                reason = shutdown_reason(c, folder, now, engine)
                if reason:
                    return drain_live(c, folder, engine, reason)
            res = engine.step(snap, now)
            emit(folder / "snapshots.jsonl", snap)
        except ReconciliationError:
            raise
        except PendingExecution as exc:
            print(str(exc), flush=True)
            time.sleep(poll_delay(poll_sec))
            continue
        except Exception as exc:
            msg = str(exc)
            if (live and engine.s["position"] and isinstance(exc, Blocked)) or any(
                k in msg
                for k in (
                    "Data collection too slow",
                    "Stale or future snapshot",
                    "HTTP 429",
                    "HTTP 5",
                    "ConnectionResetError",
                    "timed out",
                    "connection unavailable",
                    "no fresh quote",
                    "executable bid depth",
                )
            ):
                if live and engine.s["position"]:
                    try:
                        engine.protect_live_on_data_gap(datetime.now(IST))
                    except ReconciliationError:
                        raise
                    except Blocked as error:
                        print("Awaiting executable protective quote:", error, flush=True)
                if snapshot_future is None:
                    api._status_cache = None
                    api._bars_cache = None
                    api._chain_cache = None
                time.sleep(poll_delay(10.0 if "429" in msg else 3.0))
                continue
            raise

        curr_pos = engine.s.get("position")
        curr_trades_len = len(engine.s.get("trades", []))

        # ENTRY EVENT
        if curr_pos and not prev_pos:
            dec = res.get("last_decision") or {}
            print(f"\n{BG_GREEN}{BOLD} 🟢 [TRADE ENTRY] WINNER OF 51 {RESET}", flush=True)
            print(f"{CYAN}{BOLD}   Time: {now_str} IST | Strike: {curr_pos['strike']:.0f} {curr_pos['kind']} | Lots: {curr_pos['quantity']//curr_pos['lot']} ({curr_pos['quantity']} qty)")
            print(f"   Entry: ₹{curr_pos['entry']:.2f} | Outlay: ₹{curr_pos['quantity']*curr_pos['entry']:,.2f}")
            print(f"   Initial Stop: ₹{curr_pos['stop']:.2f} (-{(1-curr_pos['stop']/curr_pos['entry'])*100:.1f}%) | Target: ₹{curr_pos['target']:.2f} (+{(curr_pos['target']/curr_pos['entry']-1)*100:.1f}%)")
            print(f"   Setup Trigger: {dec.get('setup_type')}{RESET}\n", flush=True)

        # EXIT EVENT
        if curr_trades_len > prev_trades_len:
            last_t = engine.s["trades"][-1]
            pnl = last_t["net_pnl"]
            if pnl >= 0:
                print(f"\n{BG_GREEN}{BOLD} 🎯🏆 [PROFIT EXIT / TARGET HIT] {RESET}", flush=True)
                print(f"{GREEN}{BOLD}   Exit Time: {last_t['exited'][11:19]} IST | Strike: {last_t['key']}")
                print(f"   Entry: ₹{last_t['entry']:.2f} ──> Exit: ₹{last_t['exit']:.2f} (Qty: {last_t['quantity']})")
                print(f"   Gross P&L: ₹{last_t['quantity']*(last_t['exit']-last_t['entry']):+,.2f} | Fees: ₹{last_t['charges']:.2f} | NET: ₹{pnl:+,.2f}")
                print(f"   Reason: {last_t['reason']} | Updated Wallet: ₹{engine.s['equity']:,.2f}{RESET}\n", flush=True)
            else:
                print(f"\n{BG_RED}{BOLD} 🛑⚠️ [STOP LOSS EXIT] {RESET}", flush=True)
                print(f"{RED}{BOLD}   Exit Time: {last_t['exited'][11:19]} IST | Strike: {last_t['key']}")
                print(f"   Entry: ₹{last_t['entry']:.2f} ──> Exit: ₹{last_t['exit']:.2f} (Qty: {last_t['quantity']})")
                print(f"   Net Loss: ₹{pnl:+,.2f} (Fees: ₹{last_t['charges']:.2f})")
                print(f"   Reason: {last_t['reason']} | Updated Wallet: ₹{engine.s['equity']:,.2f}{RESET}\n", flush=True)

        # TRAIL RATCHET EVENT
        if curr_pos and prev_pos and prev_stop is not None and curr_pos["stop"] > prev_stop:
            print(f"{CYAN}⚡ [TRAIL RATCHET] Stop Loss raised from ₹{prev_stop:.2f} ──> ₹{curr_pos['stop']:.2f}{RESET}", flush=True)

        # ACTIVE POSITION TICK
        if curr_pos:
            opt_q = next((o for o in snap.get("options", []) if o.get("key") == curr_pos.get("key")), None)
            live_bid = (opt_q.get("bid") if opt_q else None) or curr_pos["entry"]
            mtm_v = (live_bid - curr_pos["entry"]) * curr_pos["quantity"]
            mtm_p = ((live_bid / curr_pos["entry"]) - 1.0) * 100.0 if curr_pos["entry"] > 0 else 0.0
            c_pnl = GREEN if mtm_v >= 0 else RED
            s_pnl = "▲" if mtm_v >= 0 else "▼"
            print(
                f"{BG_YELLOW}{BOLD} 🟡 ACTIVE TRADE {RESET} {curr_pos['strike']:.0f} {curr_pos['kind']} ({curr_pos['quantity']} qty) | "
                f"Entry: ₹{curr_pos['entry']:.2f} | Bid: ₹{live_bid:.2f} | "
                f"MTM: {c_pnl}{BOLD}₹{mtm_v:+,.2f} ({s_pnl}{mtm_p:+.2f}%){RESET} | "
                f"SL: ₹{curr_pos['stop']:.2f} | TP: ₹{curr_pos['target']:.2f}",
                flush=True,
            )

        now_mono = time.monotonic()
        if now_mono - last_scoreboard_time >= 30.0:
            spot_val = snap.get("spot_live", {}).get("ltp") or snap["bars"][-1]["close"]
            vix_val = snap.get("vix", {}).get("value") or 0.0
            pnl_tot = engine.s["equity"] - engine.s["day_start"]
            pnl_c = GREEN if pnl_tot >= 0 else RED
            t_list = engine.s.get("trades", [])
            w_c = sum(1 for t in t_list if t["net_pnl"] > 0)
            l_c = sum(1 for t in t_list if t["net_pnl"] < 0)
            print(
                f"{BOLD}──────────────────────────────────────────────────────────────────────────────────{RESET}\n"
                f" ⏰ {now_str} IST | 📈 NIFTY: {spot_val:,.2f} | ⚡ India VIX: {vix_val:.2f} | "
                f"Wallet: ₹{engine.s['cash']:,.2f} | Equity: ₹{engine.s['equity']:,.2f} | Day P&L: {pnl_c}{BOLD}₹{pnl_tot:+,.2f} ({pnl_tot/engine.s['day_start']*100:+.2f}%){RESET} | "
                f"Trades: {len(t_list)} ({w_c}W / {l_c}L)\n"
                f"{BOLD}──────────────────────────────────────────────────────────────────────────────────{RESET}",
                flush=True,
            )
            last_scoreboard_time = now_mono
            last_heartbeat_time = now_mono
        elif not curr_pos and now_mono - last_heartbeat_time >= 10.0:
            spot_val = snap.get("spot_live", {}).get("ltp") or snap["bars"][-1]["close"]
            vix_val = snap.get("vix", {}).get("value") or 0.0
            print(f"{DIM}[{now_str} IST] ⚪ Scanning market... NIFTY: {spot_val:,.2f} | VIX: {vix_val:.2f} | Equity: ₹{engine.s['equity']:,.2f}{RESET}", flush=True)
            last_heartbeat_time = now_mono

        prev_pos = copy.deepcopy(curr_pos)
        prev_trades_len = curr_trades_len
        prev_stop = curr_pos["stop"] if curr_pos else None

        engine.reports()
        time.sleep(poll_delay(poll_sec))

    engine.reports()
    pnl = engine.s["equity"] - c["initial_wallet"]
    print(f"\n{BOLD}{BG_CYAN}══════════════════════════════════════════════════════════════════════════════════{RESET}")
    print(f"{BOLD}{BG_CYAN}  🏁 FINAL AUDIT SUMMARY — WINNER OF 51                                           {RESET}")
    print(f"{BOLD}{BG_CYAN}══════════════════════════════════════════════════════════════════════════════════{RESET}")
    print(f"Ending Equity: ₹{engine.s['equity']:,.2f} | Net P&L: ₹{pnl:+,.2f} ({(pnl/c['initial_wallet'])*100:+.2f}%)")
    trades = engine.s.get("trades", [])
    wins = sum(1 for t in trades if t["net_pnl"] > 0)
    losses = sum(1 for t in trades if t["net_pnl"] < 0)
    print(f"Total Trades: {len(trades)} ({wins}W / {losses}L, Win Rate: {(wins/len(trades)*100 if trades else 0):.1f}%) | Max DD: ₹{engine.s.get('max_drawdown', 0.0):,.2f}")
    print(f"Audit files saved in: {folder}\n", flush=True)


def run_replay(c: dict, folder: Path, input_path: str, close_at_end=True, *, strategy_benchmark=False):
    """Square off at every session boundary. Accept the old close_at_end argument for API compatibility."""
    folder.mkdir(parents=True, exist_ok=True)
    engine = QuickPracticeEngine(c, folder, replay=True, strategy_benchmark=strategy_benchmark)
    print("Replay sizing:", "6dad60e synthetic strategy benchmark" if strategy_benchmark else "production capital headroom and stressed stop risk")
    atomic(folder / "effective_config.json", c)
    print_banner(c, folder)
    print(f"Replaying snapshots from: {input_path}...")
    count = 0
    previous = previous_time = None
    opener = gzip.open if str(input_path).endswith(".gz") else open
    with opener(input_path, "rt", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            snap = json.loads(line)
            now_dt = stamp(snap["timestamp"])
            if previous is not None:
                if now_dt <= previous_time:
                    raise Blocked("Snapshot time must increase strictly")
                boundary = previous_time.date() != now_dt.date()
                engine.step(previous, session_end=boundary)
            previous, previous_time = snap, now_dt
            count += 1
    if previous is not None:
        engine.step(previous, session_end=True)
    engine.reports()
    pnl = engine.s["equity"] - c["initial_wallet"]
    print(f"✓ Replayed {count} snapshots.")
    print(
        f"Ending Equity: ₹{engine.s['equity']:,.2f} | Net P&L: ₹{pnl:+,.2f} ({(pnl / c['initial_wallet']) * 100:+.2f}%)"
    )
    trades = engine.s.get("trades", [])
    wins = sum(1 for t in trades if t["net_pnl"] > 0)
    losses = sum(1 for t in trades if t["net_pnl"] < 0)
    print(f"Trades: {len(trades)} ({wins}W / {losses}L) | Max DD: ₹{engine.s.get('max_drawdown', 0.0):,.2f}")


def show_status(c: dict):
    print(
        json.dumps(
            {
                "bot_name": "Winner of 51 (A19 [g] — Chennai_WideRunner_32 [g])",
                "default_mode": "practice",
                "fast_tick_enabled": bool(c.get("fast_tick_enabled")),
                "ultra_low_vix_enabled": bool(c.get("ultra_low_vix_enabled")),
                "live_available": bool((c.get("execution") or {}).get("live_enabled")),
                "profit_floor": c.get("profit_floor"),
                "initial_wallet": c["initial_wallet"],
                "capital_floor": c["capital_floor"],
                "buffered_entry_halt": c["capital_floor"] + c["safety_buffer"],
                "max_trades_day": c.get("max_trades_day", 4),
                "max_lots": c.get("max_lots", 2),
                "setups": [
                    "1M_MOMENTUM (Fast momentum break)",
                    "FAST_TICK_BREAKOUT (Sub-minute spot tick thrust)",
                    "MORNING_TWAP_BRK (09:42-11:50 morning expansion)",
                    "G_FLAG_BRK (Consolidation flag breakout)",
                ],
                "step_trailing_stop_levels": c.get("step_trail_levels"),
                "regimes": c.get("adaptive_routing") or {"low_vix_regime": c.get("low_vix_regime")},
                "status": "PAPER_AND_LIVE_USE_SHARED_SIGNAL_ENGINE",
            },
            indent=2,
        )
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=["run", "replay", "status"], default="run", nargs="?")
    p.add_argument("--config", default="config_fast_practice_50k.json")
    p.add_argument("--wallet", type=float, default=None)
    p.add_argument("--folder", default=None)
    p.add_argument("--mode", choices=("practice", "live"), default="practice")
    p.add_argument("--confirm-live", action="store_true")
    p.add_argument("--constituents-csv", help="Official Nifty 50 CSV for a dated membership refresh")
    p.add_argument("--input", default=None)
    p.add_argument(
        "--close-at-tape-end",
        action="store_true",
        help="Replay compatibility flag. The last executable snapshot of each session now triggers square-off by default.",
    )
    p.add_argument("--strategy-benchmark", action="store_true",
                   help="Reproduce historical strategy sizing on synthetic replay only")
    a = p.parse_args()
    if a.strategy_benchmark and a.command != "replay":
        p.error("--strategy-benchmark requires replay")

    cfg_file = DIR_PATH / a.config if not Path(a.config).is_absolute() else Path(a.config)
    c = load_fast_config(cfg_file)
    if a.close_at_tape_end and a.command != "replay":
        p.error("--close-at-tape-end is replay-only")
    if a.mode == "live" and (
        a.command != "run" or not a.confirm_live or not (c.get("execution") or {}).get("live_enabled")
    ):
        p.error("Live execution requires run --mode live --confirm-live and an enabled live configuration")
    if a.confirm_live and a.mode != "live":
        p.error("--confirm-live requires --mode live")
    if a.wallet is not None:
        c["initial_wallet"] = finite(a.wallet)
        if c["initial_wallet"] <= c["capital_floor"] + c["safety_buffer"]:
            p.error("Wallet must exceed the buffered capital floor")

    if a.command == "status":
        show_status(c)
        return

    folder = DIR_PATH / (a.folder or ("live_order_session" if a.mode == "live" else "run_session"))

    if a.command == "replay":
        if not a.input:
            raise Blocked("Replay requires --input snapshots.jsonl")
        run_replay(c, folder, a.input, strategy_benchmark=a.strategy_benchmark)
        return

    run_live(c, folder, a.mode, a.constituents_csv)


if __name__ == "__main__":
    main()
