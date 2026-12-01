"""Fast 1-minute + multi-second tick PRACTICE engine (read-only Upstox market data only)."""
from __future__ import annotations

from collections import deque
import copy
import csv
from datetime import date, datetime, timedelta
import json
import math
from pathlib import Path
import time
import urllib.parse

from core import (
    Blocked,
    DEFAULTS as BASE_DEFAULTS,
    INDEX,
    IST,
    PaperEngine,
    STOP_RISK_DEFAULTS,
    affordable_lots,
    atomic,
    ema,
    finite,
    option_ok,
    entry_risk_budgets,
    stressed_stop_fraction,
    stamp,
)
from adaptive import PROFILE_KEYS, check_override, check_config, effective_profile, profile_name, regime_metrics, strong_trend
from market import EnrichedUpstox, _previous_close
from strategies import rsi
from live_broker import MANDATORY_EXITS, PendingExecution, ReconciliationError

FAST_TICK_MIN_VIX = 14.0
FAST_TICK_MIN_EFFICIENCY = 0.45

FAST_DEFAULTS = {
    **BASE_DEFAULTS,
    **STOP_RISK_DEFAULTS,
    "engine_version": "0.2-fast",
    "timeframe": "1m+2.5s",
    "poll_seconds": 2.5,
    "capital_floor": 30000.0,
    "safety_buffer": 2000.0,
    "planned_risk": 2500.0,
    "daily_loss_limit": 4000.0,
    "daily_profit_lock": 1200.0,
    "dynamic_risk_scaling": True,
    "max_lots": 1,
    "target_delta": 0.58,
    "max_trades_day": 4,
    "max_loss_streak": 2,
    "stop_fraction": 0.10,
    "target_fraction": 0.21,
    "breakeven_activation_fraction": 0.07,
    "breakeven_lock_fraction": 0.025,
    "trail_activation_fraction": 0.10,
    "trail_fraction": 0.05,
    "max_spread_fraction": 0.02,
    "delta_min": 0.40,
    "delta_max": 0.65,
    "max_theta_fraction": 0.20,
    "max_gamma_move": 0.35,
    "max_vega_shock_fraction": 1.0,
    "rsi_overbought": 75.0,
    "rsi_oversold": 25.0,
    "bar_stale_seconds": 120,
    "quote_clock_skew_seconds": 2.0,
    "breadth_min_names": 45,
    "breadth_agreement": 0.55,
    "use_delta_breadth": True,
    "delta_breadth_agreement": 0.56,
    "delta_breadth_min_seconds": 900.0,
    "delta_breadth_max_seconds": 1500.0,
    "vix_min": 14.0,
    "vix_max": 35.0,
    "trend_efficiency_min": 0.25,
    "ema_sep_atr_min": 0.40,
    "morning_brk_enabled": True,
    "morning_brk_only_when_no_setup": False,
    "morning_brk_start": "09:45",
    "morning_brk_end": "11:45",
    "morning_brk_eff_min": 0.36,
    "morning_brk_esep_min": 0.25,
    "tick_trigger_pts": 5.0,
    "tick_window_seconds": 20,
    "tick_min_samples": 3,
    "entry_start_clock": "09:20",
    "entry_end_clock": "14:00",
    "force_exit_clock": "15:15",
    "pending_ttl_seconds": 30,
    "cooldown_minutes": 5,
    "direction_cooldown_minutes": 15,
    "max_hold_minutes": 45,
    "max_premium_loss_fraction": 0.45,
    "lunch_shield_enabled": False,
    "lunch_shield_start": "12:15",
    "lunch_shield_end": "13:05",
    "lunch_shield_eff_min": 0.40,
    "early_stall_exit": False,
    "early_stall_max_vix": 0.0,
    "stall_minutes": 11.0,
    "loss_streak_single_lot": False,
    "loss_streak_lot_cap": 1,
    "g_flag_enabled": False,
    "step_trail_levels": [],
    "event_windows": [],
    "low_vix_regime": None,
    "adaptive_routing": None,
    "ultra_low_vix_enabled": None,
    "fast_tick_enabled": None,
    "fast_tick_min_vix": None,
    "fast_tick_min_efficiency": None,
    "max_tick_chase_fraction": None,
    "max_tick_spot_chase_fraction": None,
    "profit_floor": None,
    "streaming": None,
    "execution": None,
}


def _validate_fast_flat(c: dict) -> dict:
    stressed_stop_fraction(c, c["stop_fraction"])
    if not 0 < finite(c["max_premium_loss_fraction"]) <= 0.45:
        raise Blocked("Account premium ceiling exceeds 45%")
    execution = c.get("execution") or {}
    if execution.get("live_enabled") and execution.get("native_risk_exit"):
        raise Blocked("Native exits cannot enforce explicit contract freeze slices")
    for key in ("ultra_low_vix_enabled", "fast_tick_enabled"):
        if c.get(key) is not None and type(c[key]) is not bool:
            raise Blocked(key + " must be a boolean")
    for key, minimum in (
        ("fast_tick_min_vix", FAST_TICK_MIN_VIX),
        ("fast_tick_min_efficiency", FAST_TICK_MIN_EFFICIENCY),
    ):
        value = c.get(key)
        if value is not None and (type(value) not in (int, float) or finite(value) < minimum):
            raise Blocked(key + " is below its minimum")
    if c.get("fast_tick_min_efficiency") is not None and finite(c["fast_tick_min_efficiency"]) > 1:
        raise Blocked("Invalid tick efficiency threshold")
    for k, v in FAST_DEFAULTS.items():
        if k == "early_stall_max_vix":
            evx = finite(c[k])
            if evx < 0 or (evx > 0 and not 5.0 <= evx <= 40.0):
                raise Blocked("Invalid early_stall_max_vix bound")
            continue
        if isinstance(v, (int, float)) and not isinstance(v, bool) and finite(c[k]) <= 0:
            raise Blocked("Fast config must be positive: " + k)
    if not isinstance(c["dynamic_risk_scaling"], bool):
        raise Blocked("dynamic_risk_scaling must be a boolean")
    if not isinstance(c["use_delta_breadth"], bool):
        raise Blocked("use_delta_breadth must be a boolean")
    if not isinstance(c["morning_brk_enabled"], bool):
        raise Blocked("morning_brk_enabled must be a boolean")
    for bk in (
        "morning_brk_only_when_no_setup",
        "lunch_shield_enabled",
        "early_stall_exit",
        "loss_streak_single_lot",
        "g_flag_enabled",
    ):
        if not isinstance(c[bk], bool):
            raise Blocked(bk + " must be a boolean")
    if int(c["loss_streak_lot_cap"]) != c["loss_streak_lot_cap"] or int(c["loss_streak_lot_cap"]) < 1:
        raise Blocked("loss_streak_lot_cap must be a positive integer")
    if not 0 < c["lunch_shield_eff_min"] < 1:
        raise Blocked("Invalid fraction: lunch_shield_eff_min")
    if not c["lunch_shield_start"] < c["lunch_shield_end"]:
        raise Blocked("Invalid lunch shield clock bounds")
    if not isinstance(c["step_trail_levels"], list):
        raise Blocked("step_trail_levels must be a list")
    for lvl in c["step_trail_levels"]:
        if not isinstance(lvl, (list, tuple)) or len(lvl) != 2:
            raise Blocked("Each step_trail_levels entry must be [gain_thresh, lock_fraction]")
        g_th, l_fr = finite(lvl[0]), finite(lvl[1])
        if not 0 < l_fr < g_th < 5.0:
            raise Blocked("Invalid step_trail_levels bounds")
    if not 0.0 < float(c["target_delta"]) < 1.0:
        raise Blocked("target_delta must be between 0 and 1")
    if int(c["max_lots"]) != c["max_lots"] or int(c["max_lots"]) < 1:
        raise Blocked("max_lots must be a positive integer")
    if not 0 < c["capital_floor"] + c["safety_buffer"] < c["initial_wallet"]:
        raise Blocked("Invalid capital floor/buffer")
    if c["engine_version"] != "0.2-fast":
        raise Blocked("Wrong fast engine version")
    for k in (
        "stop_fraction",
        "target_fraction",
        "breakeven_activation_fraction",
        "breakeven_lock_fraction",
        "trail_activation_fraction",
        "trail_fraction",
        "slippage_fraction",
        "max_spread_fraction",
        "max_premium_loss_fraction",
        "trend_efficiency_min",
    ):
        if not 0 < c[k] < 1:
            raise Blocked("Invalid fraction: " + k)
    if c["breakeven_lock_fraction"] >= c["breakeven_activation_fraction"]:
        raise Blocked("breakeven_lock_fraction must be below breakeven_activation_fraction")
    if c["breakeven_activation_fraction"] > c["trail_activation_fraction"]:
        raise Blocked("breakeven_activation_fraction cannot exceed trail_activation_fraction")
    if not 0 < c["rsi_oversold"] < 50 < c["rsi_overbought"] < 100:
        raise Blocked("Invalid RSI bounds")
    if c["direction_cooldown_minutes"] < c["cooldown_minutes"]:
        raise Blocked("direction_cooldown_minutes cannot be less than cooldown_minutes")
    if not 0.5 < c["breadth_agreement"] <= 1:
        raise Blocked("Breadth agreement must exceed half")
    if not 0.5 < c["delta_breadth_agreement"] <= 1:
        raise Blocked("Delta breadth agreement must exceed half")
    if c["delta_breadth_min_seconds"] >= c["delta_breadth_max_seconds"]:
        raise Blocked("delta_breadth_min_seconds must be below delta_breadth_max_seconds")
    if not 0 < c["quote_clock_skew_seconds"] <= 10.0:
        raise Blocked("quote_clock_skew_seconds must be within (0, 10]")
    if not 1 <= c["breadth_min_names"] <= 50:
        raise Blocked("Invalid breadth coverage")
    if not 0 < c["delta_min"] < c["delta_max"] < 1 or not c["vix_min"] < c["vix_max"]:
        raise Blocked("Invalid exposure bounds")
    if not c["entry_start_clock"] < c["entry_end_clock"] <= c["force_exit_clock"]:
        raise Blocked("Invalid clock bounds")
    for event in c["event_windows"]:
        if stamp(event["start"]) >= stamp(event["end"]) or not event.get("label"):
            raise Blocked("Invalid event window")
    return c


def load_fast_config(path: str | Path | None = None) -> dict:
    c = copy.deepcopy(FAST_DEFAULTS)
    if path:
        supplied = json.loads(Path(path).read_text(encoding="utf-8"))
        unknown = set(supplied) - set(c)
        if unknown:
            raise Blocked("Unknown fast config keys: " + str(sorted(unknown)))
        c.update(supplied)
    _validate_fast_flat(c)
    lv = c.get("low_vix_regime")
    if lv is not None:
        if not isinstance(lv, dict):
            raise Blocked("low_vix_regime must be a dict or null")
        if "enabled" in lv and not isinstance(lv["enabled"], bool):
            raise Blocked("low_vix_regime.enabled must be a boolean")
        check_override(lv, PROFILE_KEYS | {"enabled"}, c)
        merged = {**c, **{k: v for k, v in lv.items() if k != "enabled"}, "low_vix_regime": None}
        _validate_fast_flat(merged)
    check_config(c, _validate_fast_flat)
    # An omitted optional section must preserve pre-upgrade wallet fingerprints.
    return {k: v for k, v in c.items() if v is not None or k == "low_vix_regime"}


class FastUpstox(EnrichedUpstox):
    """Rate-budgeted 1-minute candle + real-time spot/option tick adapter. Read-only GETs only."""

    def __init__(self, membership_path: str | Path, futures_key: str | None = None, config=None, stream=None):
        super().__init__(membership_path, futures_key=futures_key)
        self.extra_quote_keys = [INDEX] + self.extra_quote_keys
        self._contracts_day: str | None = None
        self._expiry: str | None = None
        self._meta: dict = {}
        self._status_cache: tuple[float, str] | None = None
        self._chain_cache: tuple[float, list] | None = None
        self._bars_cache: tuple[float, list] | None = None
        self.live_ticks: list[dict] = []
        self.config = config or {}
        self.stream = stream

    def candles_1m(self, start: str | None = None, end: str | None = None) -> list[dict]:
        key = urllib.parse.quote(INDEX, safe="")
        path = f"/v3/historical-candle/intraday/{key}/minutes/1"
        if start:
            path = f"/v3/historical-candle/{key}/minutes/1/{end}/{start}"
        raw = self.get(path)["candles"]
        return [
            dict(
                timestamp=r[0],
                open=r[1],
                high=r[2],
                low=r[3],
                close=r[4],
                volume=r[5],
            )
            for r in sorted(raw, key=lambda r: stamp(r[0]))
        ]

    def _refresh_status(self, now_mono: float) -> str:
        if self._status_cache is None or (now_mono - self._status_cache[0]) >= 30.0:
            st = self.get("/v2/market/status/NSE")["status"]
            self._status_cache = (now_mono, st)
        return self._status_cache[1]

    def _refresh_contracts(self, today: date) -> tuple[str, dict]:
        day_s = today.isoformat()
        if self._contracts_day != day_s or not self._expiry:
            contracts = self.get("/v2/option/contract", {"instrument_key": INDEX})
            expiry_overlay = (self.config.get("adaptive_routing") or {}).get("expiry_overlay", {})
            expiries = sorted(
                {
                    x["expiry"]
                    for x in contracts
                    if 2 <= (date.fromisoformat(x["expiry"]) - today).days <= 14
                    or (expiry_overlay.get("enabled") and x["expiry"] == day_s)
                }
            )
            if not expiries:
                raise Blocked("No eligible Nifty option expiry in the contract feed")
            self._chain_cache = None
            self._expiry = expiries[0]
            self._meta = {x["instrument_key"]: x for x in contracts if x["expiry"] == self._expiry}
            self._contracts_day = day_s
        return self._expiry, self._meta

    def _refresh_chain(self, now_mono: float, expiry: str) -> list:
        if self._chain_cache is None or (now_mono - self._chain_cache[0]) >= 10.0:
            chain = self.get("/v2/option/chain", {"instrument_key": INDEX, "expiry_date": expiry})
            self._chain_cache = (now_mono, chain)
        return self._chain_cache[1]

    def _refresh_bars(self, begin: datetime, now_mono: float) -> list[dict]:
        need_fetch = self._bars_cache is None or (now_mono - self._bars_cache[0]) >= 10.0
        if not need_fetch and self._bars_cache is not None and self._bars_cache[1]:
            last_end = stamp(self._bars_cache[1][-1]["timestamp"]) + timedelta(minutes=1)
            # Fetch promptly once the active minute finishes + 2s grace.
            if (begin - last_end).total_seconds() >= 62.0:
                need_fetch = True
        if need_fetch:
            bars = self.candles_1m()
            if len(bars) < 180:
                prior = self.candles_1m(
                    (begin.date() - timedelta(days=5)).isoformat(),
                    (begin.date() - timedelta(days=1)).isoformat(),
                )
                first_cur = stamp(bars[0]["timestamp"]) if bars else None
                prior = [b for b in prior if first_cur is None or stamp(b["timestamp"]) < first_cur]
                bars = prior + bars
            self._bars_cache = (now_mono, bars)
        bars = [b for b in self._bars_cache[1] if stamp(b["timestamp"]) + timedelta(minutes=1) <= begin]
        return bars[-180:]

    def snapshot(self, pinned_keys: set[str] | None = None) -> dict:
        if stamp(self.membership["membership_as_of"]).date() != datetime.now(IST).date():
            raise Blocked("Refresh constituent membership with setup for this session")
        begin = datetime.now(IST)
        now_mono = time.monotonic()
        status = self._refresh_status(now_mono)
        if status != "NORMAL_OPEN":
            self._status_cache = None
            raise Blocked("Exchange not NORMAL_OPEN: " + status)
        expiry, meta = self._refresh_contracts(begin.date())
        chain = self._refresh_chain(now_mono, expiry)
        bars = self._refresh_bars(begin, now_mono)
        ref_spot = float(bars[-1]["close"]) if bars else None
        if self.live_ticks:
            ref_spot = float(self.live_ticks[-1]["ltp"])

        options = []
        pinned = pinned_keys or set()
        for row in chain:
            strike = float(row["strike_price"])
            if ref_spot is not None and abs(strike - ref_spot) > 1000.0:
                # Keep pinned open-position keys even if far from spot.
                c_key = row.get("call_options", {}).get("instrument_key")
                p_key = row.get("put_options", {}).get("instrument_key")
                if c_key not in pinned and p_key not in pinned:
                    continue
            for side, kind in [("call_options", "CE"), ("put_options", "PE")]:
                raw = row.get(side, {})
                key = raw.get("instrument_key")
                if key not in meta:
                    continue
                md, g = raw.get("market_data", {}), raw.get("option_greeks", {})
                options.append(
                    dict(
                        key=key,
                        kind=kind,
                        expiry=expiry,
                        strike=strike,
                        lot=meta[key]["lot_size"],
                        tick_size=finite(meta[key]["tick_size"]) / 100 if meta[key].get("tick_size") else None,
                        freeze_quantity=meta[key].get("freeze_quantity"),
                        underlying=meta[key].get("underlying_key"),
                        bid=md.get("bid_price"),
                        ask=md.get("ask_price"),
                        bid_qty=md.get("bid_qty"),
                        ask_qty=md.get("ask_qty"),
                        oi=md.get("oi"),
                        volume=md.get("volume"),
                        greeks=g,
                    )
                )

        keys = list(dict.fromkeys([o["key"] for o in options] + list(self.extra_quote_keys)))
        streamed, stream_ticks = {}, []
        if self.stream:
            self.stream.subscribe(keys)
            streamed, stream_ticks = self.stream.read(keys, datetime.now(IST))
        missing = [k for k in keys if k not in streamed]
        bykey = dict(streamed)
        for offset in range(0, len(missing), 400):
            batch = self.get("/v2/market-quote/quotes", {"instrument_key": ",".join(missing[offset:offset+400])})
            bykey.update((q["instrument_token"], q) for q in batch.values())
        self.last_quotes = bykey
        for o in options:
            q = bykey.get(o["key"], {})
            depth = q.get("depth", {})
            buy, sell = depth.get("buy", []), depth.get("sell", [])
            o["quote_time"] = q.get("timestamp") if buy and sell else None
            if buy and sell:
                o.update(
                    bid=buy[0]["price"],
                    bid_qty=buy[0]["quantity"],
                    ask=sell[0]["price"],
                    ask_qty=sell[0]["quantity"],
                )

        bquotes = []
        for m in self.membership["members"]:
            q = bykey.get(m["key"])
            if not q:
                continue
            bquotes.append(
                dict(
                    key=m["key"],
                    timestamp=q.get("timestamp"),
                    last=q.get("last_price"),
                    previous_close=_previous_close(q),
                    day_open=q.get("ohlc", {}).get("open"),
                )
            )

        spot_q = bykey.get(INDEX, {})
        spot_ltp = spot_q.get("last_price")
        spot_ts = spot_q.get("timestamp")
        spot_source = "ws" if INDEX in streamed and stream_ticks else "rest"
        incoming = stream_ticks or ([dict(timestamp=spot_ts, ltp=float(spot_ltp))]
                                   if spot_ltp is not None and spot_ts else [])
        for tick in incoming:
            if not self.live_ticks or stamp(tick["timestamp"]) > stamp(self.live_ticks[-1]["timestamp"]):
                self.live_ticks.append({**tick, "source": spot_source})
        cutoff = begin - timedelta(seconds=2 * self.config.get("tick_window_seconds", FAST_DEFAULTS["tick_window_seconds"]))
        self.live_ticks = [t for t in self.live_ticks if stamp(t["timestamp"]) >= cutoff]

        vix_q = bykey.get("NSE_INDEX|India VIX", {})
        end = datetime.now(IST)
        return dict(
            timestamp=end.isoformat(),
            collected_from=begin.isoformat(),
            source="upstox-fast-1m-v02",
            quote_transport="rest" if not streamed else ("hybrid" if missing else "websocket"),
            market_status=status,
            underlying=INDEX,
            bar_minutes=1,
            bars=bars,
            spot_live=dict(
                timestamp=spot_ts,
                source=spot_source,
                ltp=spot_ltp,
                open=spot_q.get("ohlc", {}).get("open"),
                high=spot_q.get("ohlc", {}).get("high"),
                low=spot_q.get("ohlc", {}).get("low"),
            ),
            ticks=list(self.live_ticks),
            options=options,
            breadth=dict(
                timestamp=end.isoformat(),
                universe="NIFTY50",
                expected=50,
                membership_as_of=self.membership["membership_as_of"],
                quotes=bquotes,
            ),
            vix=dict(timestamp=vix_q.get("timestamp"), value=vix_q.get("last_price")),
        )


def validate_fast_snapshot(s: dict, now: datetime, c: dict) -> None:
    ts = stamp(s["timestamp"])
    if s.get("underlying") != INDEX or s.get("market_status") != "NORMAL_OPEN":
        raise Blocked("Wrong underlying or market closed")
    if not 0 <= (now - ts).total_seconds() <= c["snapshot_max_age_seconds"]:
        raise Blocked("Stale or future snapshot")
    if not 0 <= (ts - stamp(s["collected_from"])).total_seconds() <= c["snapshot_max_age_seconds"]:
        raise Blocked("Data collection too slow")
    bars = s["bars"]
    if len(bars) < 60:
        raise Blocked("Need at least 60 completed 1-minute candles")
    stamps = [stamp(b["timestamp"]) for b in bars]
    if stamps != sorted(set(stamps)):
        raise Blocked("Duplicate or unordered 1-minute candles")
    if stamps[-1] + timedelta(minutes=1) > ts:
        raise Blocked("Incomplete 1-minute candle / future information")
    if (ts - stamps[-1] - timedelta(minutes=1)).total_seconds() > c["bar_stale_seconds"]:
        raise Blocked("1-minute underlying candles are stale")
    for b in bars:
        o, h, l, cl = [finite(b[x]) for x in ("open", "high", "low", "close")]
        if l <= 0 or h < max(o, cl, l) or l > min(o, cl):
            raise Blocked("Malformed 1-minute OHLC")
    keys = [o["key"] for o in s["options"]]
    if len(keys) != len(set(keys)):
        raise Blocked("Duplicate option instrument keys")


def _sign(v: float) -> int:
    return 1 if v > 0 else -1 if v < 0 else 0


def _fast_fresh(value, now: datetime, seconds: float, skew_seconds: float = 0.0) -> bool:
    try:
        age = (now - stamp(value)).total_seconds()
        return -skew_seconds <= age <= seconds
    except (ValueError, TypeError, Blocked):
        return False


def _fast_option_ok(o: dict, now: datetime, c: dict) -> bool:
    try:
        qt = stamp(o["quote_time"])
        skew = float(c.get("quote_clock_skew_seconds", 2.0))
        eval_now = qt if 0 < (qt - now).total_seconds() <= skew else now
    except (KeyError, TypeError, ValueError, Blocked):
        eval_now = now
    return option_ok(o, eval_now, c)


def _fast_macd_series(closes: list[float]) -> list[float]:
    if len(closes) < 26:
        return [ema(closes[:i], 12) - ema(closes[:i], 26) for i in range(26, len(closes) + 1)]
    k12, k26 = 2.0 / 13.0, 2.0 / 27.0
    e12 = e26 = closes[0]
    for v in closes[1:25]:
        e12 += (v - e12) * k12
        e26 += (v - e26) * k26
    out = []
    for v in closes[25:]:
        e12 += (v - e12) * k12
        e26 += (v - e26) * k26
        out.append(e12 - e26)
    return out


def fast_breadth_evidence(s: dict, now: datetime, c: dict) -> tuple[int, str]:
    skew = float(c.get("quote_clock_skew_seconds", 2.0))
    b = s.get("breadth", {})
    if not _fast_fresh(b.get("timestamp"), now, c["quote_max_age_seconds"], skew):
        return 0, "BREADTH_MISSING_OR_STALE"
    rows = b.get("quotes", [])
    valid = []
    for q in rows:
        if not _fast_fresh(q.get("timestamp"), now, c["quote_max_age_seconds"], skew):
            continue
        last = finite(q["last"])
        ref = q.get("day_open")
        if ref is None or float(ref) <= 0:
            ref = q.get("previous_close")
        if ref is not None and finite(ref) > 0 and last > 0:
            valid.append((last, float(ref)))
    if len(valid) < c["breadth_min_names"]:
        return 0, "BREADTH_COVERAGE_TOO_LOW"
    up = sum(1 for last, ref in valid if last > ref) / len(valid)
    down = sum(1 for last, ref in valid if last < ref) / len(valid)
    direction = 1 if up >= c["breadth_agreement"] else -1 if down >= c["breadth_agreement"] else 0
    return direction, f"{len(valid)}/50 fresh vs_open; adv={up:.1%}, dec={down:.1%}"


def fast_positioning_evidence(s: dict, now: datetime, c: dict, ref_spot: float) -> tuple[int, str]:
    skew = float(c.get("quote_clock_skew_seconds", 2.0))
    paired = {}
    try:
        for o in s["options"]:
            if not _fast_fresh(o.get("quote_time"), now, c["quote_max_age_seconds"], skew):
                continue
            strike = finite(o["strike"])
            if abs(strike - ref_spot) > 500.0:
                continue
            oi = finite(o["oi"])
            if oi < 0:
                continue
            paired.setdefault((o["expiry"], strike), {})[o["kind"]] = oi
        complete = [(k, v) for k, v in paired.items() if "CE" in v and "PE" in v]
        if len(complete) < 5:
            return 0, "OI_NEEDS_FIVE_NEAR_STRIKES"
        calls = sum(v["CE"] for _, v in complete)
        puts = sum(v["PE"] for _, v in complete)
        if calls <= 0:
            return 0, "OI_INVALID_CALL_TOTAL"
        pcr = puts / calls
        direction = 1 if 1.02 <= pcr <= 2.50 else -1 if 0.35 <= pcr <= 0.98 else 0
        return direction, f"Near-ATM PCR={pcr:.3f} ({len(complete)} strikes)"
    except (ValueError, TypeError, KeyError, Blocked):
        return 0, "OI_MISSING_OR_INVALID"


def _rolling_delta_breadth(
    s: dict,
    now: datetime,
    c: dict,
    breadth_history: deque[tuple[datetime, dict[str, float]]] | None,
) -> tuple[int, str]:
    if not c.get("use_delta_breadth", True) or breadth_history is None:
        return 0, ""
    skew = float(c.get("quote_clock_skew_seconds", 2.0))
    if breadth_history and (breadth_history[-1][0].date() != now.date() or now < breadth_history[-1][0]):
        breadth_history.clear()
    cur_map: dict[str, float] = {}
    for q in s.get("breadth", {}).get("quotes", []):
        if not _fast_fresh(q.get("timestamp"), now, c["quote_max_age_seconds"], skew):
            continue
        last = finite(q["last"]) if q.get("last") is not None else 0.0
        if last > 0:
            cur_map[q["key"]] = last
    if len(cur_map) >= c["breadth_min_names"] and (
        not breadth_history or (now - breadth_history[-1][0]).total_seconds() >= 55.0
    ):
        breadth_history.append((now, cur_map))
    min_age = float(c.get("delta_breadth_min_seconds", 900.0))
    max_age = float(c.get("delta_breadth_max_seconds", 1500.0))
    ref_map = None
    ref_age = 0.0
    for t_old, mp in breadth_history:
        age = (now - t_old).total_seconds()
        if min_age <= age <= max_age:
            ref_map = mp
            ref_age = age
            break
    if not ref_map or len(cur_map) < c["breadth_min_names"]:
        return 0, ""
    common = [k for k in cur_map if k in ref_map and ref_map[k] > 0]
    if len(common) < c["breadth_min_names"]:
        return 0, ""
    up = sum(1 for k in common if cur_map[k] > ref_map[k]) / len(common)
    down = sum(1 for k in common if cur_map[k] < ref_map[k]) / len(common)
    thr = float(c.get("delta_breadth_agreement", 0.56))
    d = 1 if up >= thr else -1 if down >= thr else 0
    return d, f"delta({int(round(ref_age / 60.0))}m) adv={up:.1%}, dec={down:.1%}"


def evaluate_fast(
    s: dict,
    c: dict,
    breadth_history: deque[tuple[datetime, dict[str, float]]] | None = None,
    metrics: dict | None = None,
) -> dict:
    now = stamp(s["timestamp"])
    skew = float(c.get("quote_clock_skew_seconds", 2.0))
    bars = s["bars"]
    closes = [finite(b["close"]) for b in bars]
    price, prev = closes[-1], closes[-2]
    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    prev_ema9 = ema(closes[:-1], 9)
    macd_series = _fast_macd_series(closes)
    macd_hist = macd_series[-1] - ema(macd_series, 9)
    roc3 = price / closes[-4] - 1.0
    don_high = max(finite(b["high"]) for b in bars[-11:-1])
    don_low = min(finite(b["low"]) for b in bars[-11:-1])
    rsi_now = rsi(closes)
    rsi_prev = rsi(closes[:-1])
    rsi_prev2 = rsi(closes[:-2])

    sig_map = {
        "ema_trend_1m": 1 if price > ema9 > ema21 else -1 if price < ema9 < ema21 else 0,
        "macd_1m": 1 if macd_series[-1] > 0 and macd_hist > 0 else -1 if macd_series[-1] < 0 and macd_hist < 0 else 0,
        "roc_3m": _sign(roc3) if abs(roc3) > 0.0005 else 0,
        "donchian_10m": 1 if price > don_high else -1 if price < don_low else 0,
        "ema_pullback_1m": (
            1
            if ema9 > ema21 and prev <= prev_ema9 and price > ema9
            else -1
            if ema9 < ema21 and prev >= prev_ema9 and price < ema9
            else 0
        ),
        "rsi_1m": (
            1
            if (54.0 < rsi_now <= c["rsi_overbought"] and rsi_now > rsi_prev2) or (rsi_prev < 32.0 <= rsi_now)
            else -1
            if (c["rsi_oversold"] <= rsi_now < 46.0 and rsi_now < rsi_prev2) or (rsi_prev > 68.0 >= rsi_now)
            else 0
        ),
    }

    # Live sub-minute / multi-second tick momentum (strictly causal ticks <= now)
    spot_live = s.get("spot_live", {})
    live_ltp = spot_live.get("ltp")
    ref_spot = finite(live_ltp) if live_ltp is not None else price
    ticks = [
        t
        for t in s.get("ticks", [])
        if _fast_fresh(t.get("timestamp"), now, c["tick_window_seconds"] * 2, skew)
        and (stamp(t["timestamp"]) - now).total_seconds() <= skew
    ]
    tick_dir = 0
    tick_delta = 0.0
    window = []
    if len(ticks) >= c["tick_min_samples"]:
        cutoff = now - timedelta(seconds=c["tick_window_seconds"])
        window = [t for t in ticks if stamp(t["timestamp"]) >= cutoff]
        if len(window) < c["tick_min_samples"]:
            window = ticks[-c["tick_min_samples"] :]
        span = (stamp(window[-1]["timestamp"]) - stamp(window[0]["timestamp"])).total_seconds()
        if span >= 4.0:
            tick_delta = finite(window[-1]["ltp"]) - finite(window[0]["ltp"])
            last_step = finite(window[-1]["ltp"]) - finite(window[-2]["ltp"])
            # Guard against post-close / settlement single-tick spikes
            if abs(last_step) <= 25.0 and abs(tick_delta) <= 45.0:
                if tick_delta >= c["tick_trigger_pts"] and last_step >= 0:
                    tick_dir = 1
                elif tick_delta <= -c["tick_trigger_pts"] and last_step <= 0:
                    tick_dir = -1

    # Live intra-minute breakout vs recent 5 completed 1m candles
    hi5 = max(finite(b["high"]) for b in bars[-5:])
    lo5 = min(finite(b["low"]) for b in bars[-5:])
    live_brk = 1 if ref_spot >= hi5 + 2.0 else -1 if ref_spot <= lo5 - 2.0 else 0

    ups_1m = sum(1 for v in sig_map.values() if v == 1)
    downs_1m = sum(1 for v in sig_map.values() if v == -1)

    metrics = metrics or regime_metrics(bars, c.get("adaptive_routing"))
    n5 = metrics["count"]
    trend_5m, trend_5m_fast = metrics["trend"], metrics["fast_trend"]
    ema9_5m, ema21_5m = metrics["ema9"], metrics["ema21"]
    eff_5m, esep_5m, esep_5m_fast = metrics["efficiency"], metrics["separation"], metrics["fast_separation"]

    # Causal 15-minute higher-timeframe bias strictly from completed 15m buckets inside s["bars"]
    grouped_15m: dict[tuple[str, int], list[dict]] = {}
    for b in bars:
        bt = stamp(b["timestamp"])
        bk15 = (bt.date().isoformat(), (bt.hour * 60 + bt.minute) // 15)
        grouped_15m.setdefault(bk15, []).append(b)
    closes_15m = [
        finite(bs[-1]["close"])
        for bk15 in sorted(grouped_15m)
        for bs in (grouped_15m[bk15],)
        if len(bs) == 15
    ]
    bias_15m = 0
    if len(closes_15m) >= 4:
        e4_15 = ema(closes_15m, min(4, len(closes_15m)))
        e10_15 = ema(closes_15m, min(10, len(closes_15m)))
        bias_15m = 1 if closes_15m[-1] > e4_15 > e10_15 else -1 if closes_15m[-1] < e4_15 < e10_15 else 0

    day_prefix = now.date().isoformat()
    today_tps = [
        (finite(b["high"]) + finite(b["low"]) + finite(b["close"])) / 3.0
        for b in bars
        if b["timestamp"].startswith(day_prefix)
    ]
    if not today_tps:
        today_tps = [(finite(b["high"]) + finite(b["low"]) + finite(b["close"])) / 3.0 for b in bars[-60:]]
    twap_day = sum(today_tps) / len(today_tps)
    high20 = max(finite(b["high"]) for b in bars[-21:-1])
    low20 = min(finite(b["low"]) for b in bars[-21:-1])

    breadth_dir, breadth_detail = fast_breadth_evidence(s, now, c)
    delta_breadth_dir, delta_breadth_detail = _rolling_delta_breadth(s, now, c, breadth_history)
    pcr_dir, pcr_detail = fast_positioning_evidence(s, now, c, ref_spot)

    vetoes: list[str] = []
    # Intraday 1m contiguity check
    for a, b in zip(bars, bars[1:]):
        ta, tb = stamp(a["timestamp"]), stamp(b["timestamp"])
        if ta.date() == tb.date() and tb - ta != timedelta(minutes=1):
            vetoes.append("INTRADAY_1M_BAR_GAP")
            break

    if breadth_detail.startswith("BREADTH_"):
        vetoes.append(breadth_detail)
    vix = s.get("vix", {})
    r = c.get("adaptive_routing")
    if not _fast_fresh(vix.get("timestamp"), now, c["quote_max_age_seconds"], skew):
        vetoes.append("VIX_MISSING_OR_STALE")
    else:
        lo = r["ultra_low"]["vix_min"] if r and c.get("ultra_low_vix_enabled") else c["vix_min"]
        hi = r["max_entry_vix"] if r else c["vix_max"]
        if vix.get("value") is None or finite(vix["value"]) < lo or (hi is not None and finite(vix["value"]) > hi):
            vetoes.append("VIX_OUTSIDE_LIMITS")
    for event in c["event_windows"]:
        if stamp(event["start"]) <= now <= stamp(event["end"]):
            vetoes.append("EVENT_BLACKOUT:" + event["label"])
    hard_vetoes = list(vetoes)
    tick_eligible = bool(
        c.get("fast_tick_enabled")
        and not hard_vetoes
        and s.get("source") == "upstox-fast-1m-v02"
        and spot_live.get("source") == "ws"
        and _fast_fresh(spot_live.get("timestamp"), now, c["quote_max_age_seconds"], skew)
        and window
        and all(t.get("source") == "ws" for t in window)
        and finite(vix["value"]) >= (c.get("fast_tick_min_vix") or FAST_TICK_MIN_VIX)
        and eff_5m >= (c.get("fast_tick_min_efficiency") or FAST_TICK_MIN_EFFICIENCY)
    )

    proposed = 0
    mode_tag = "NONE"
    # Setup A: >= 2 net 1-minute signals and live tick tape not opposing
    if ups_1m >= 2 and downs_1m <= 1 and (ups_1m - downs_1m) >= 2 and tick_dir != -1:
        proposed = 1
        mode_tag = "1M_MOMENTUM"
    elif downs_1m >= 2 and ups_1m <= 1 and (downs_1m - ups_1m) >= 2 and tick_dir != 1:
        proposed = -1
        mode_tag = "1M_MOMENTUM"

    # Setup B: Fast multi-second tick thrust + 1m/intra-bar breakout confirmation
    if tick_eligible and proposed == 0 and tick_dir == 1 and (live_brk == 1 or ups_1m >= 1) and downs_1m == 0:
        proposed = 1
        mode_tag = "FAST_TICK_BREAKOUT"
    elif tick_eligible and proposed == 0 and tick_dir == -1 and (live_brk == -1 or downs_1m >= 1) and ups_1m == 0:
        proposed = -1
        mode_tag = "FAST_TICK_BREAKOUT"

    eff_breadth_dir = breadth_dir
    if not proposed:
        vetoes.append("NO_FAST_SETUP")
    else:
        if n5 < 10:
            vetoes.append("INSUFFICIENT_5M_BARS")
        else:
            if trend_5m != proposed:
                vetoes.append("MTF_5M_TREND_MISALIGNED")
            if eff_5m < c["trend_efficiency_min"]:
                vetoes.append("LOW_5M_TREND_EFFICIENCY")
            if esep_5m < c["ema_sep_atr_min"]:
                vetoes.append("LOW_5M_EMA_SEPARATION")
        # Reject single opposing breadth as well as double breadth+OI conflict,
        # unless rolling 15-25m breadth flow confirms an intraday reversal in the setup direction.
        if delta_breadth_dir and delta_breadth_dir == proposed:
            eff_breadth_dir = proposed
        if eff_breadth_dir == -proposed:
            vetoes.append("COUNTER_BREADTH_VETO")
        if (proposed == 1 and eff_breadth_dir == -1 and pcr_dir == -1) or (
            proposed == -1 and eff_breadth_dir == 1 and pcr_dir == 1
        ):
            vetoes.append("DOUBLE_COUNTER_TREND_VETO")
        # Block entering directly into 1-minute RSI exhaustion
        if proposed == 1 and rsi_now > c["rsi_overbought"]:
            vetoes.append("RSI_OVERBOUGHT")
        elif proposed == -1 and rsi_now < c["rsi_oversold"]:
            vetoes.append("RSI_OVERSOLD")

    def final_gates(direction, effective_breadth):
        if not direction:
            return []
        clock = now.strftime("%H:%M")
        if c.get("lunch_shield_enabled") and c["lunch_shield_start"] <= clock <= c["lunch_shield_end"]:
            shield_br = delta_breadth_dir if delta_breadth_dir == direction else breadth_dir
            if eff_5m < c["lunch_shield_eff_min"] or shield_br != direction:
                return ["LUNCH_CHOP_SHIELD"]
        conviction = c.get("_conviction_min")
        if conviction is not None and (eff_5m < conviction or effective_breadth != direction):
            return ["HIGH_CONVICTION_REQUIRED"]
        return []

    if not vetoes:
        vetoes.extend(final_gates(proposed, eff_breadth_dir))
    primary_setup, primary_vetoes = mode_tag, list(vetoes)

    # Setup C: Morning TWAP + 20m Breakout (09:45-11:45) catches early institutional trends
    # before slow 5m EMA21 crosses, verified by fast 5m EMA(5,13), 15m non-opposition, 15m delta breadth & PCR.
    if (
        vetoes
        and not hard_vetoes
        and c.get("morning_brk_enabled", True)
        and c.get("morning_brk_start", "09:45") <= now.strftime("%H:%M") < c.get("morning_brk_end", "11:45")
        and n5 >= 10
        and eff_5m >= c.get("morning_brk_eff_min", 0.36)
        and esep_5m_fast >= c.get("morning_brk_esep_min", 0.25)
    ):
        brk_dir = 0
        if (
            ups_1m >= 3
            and price > twap_day
            and price > high20
            and trend_5m_fast == 1
            and bias_15m != -1
            and delta_breadth_dir == 1
            and pcr_dir == 1
            and rsi_now <= 73.0
        ):
            brk_dir = 1
        elif (
            downs_1m >= 3
            and price < twap_day
            and price < low20
            and trend_5m_fast == -1
            and bias_15m != 1
            and delta_breadth_dir == -1
            and pcr_dir == -1
            and rsi_now >= 27.0
        ):
            brk_dir = -1
        if brk_dir:
            proposed = brk_dir
            mode_tag = "MORNING_TWAP_BRK"
            vetoes = final_gates(brk_dir, brk_dir)
            eff_breadth_dir = brk_dir

    # Setup D ([g] Jakeschincariol/day-trader-skill): Bull/Bear Flag Continuation
    if (
        c.get("g_flag_enabled")
        and not hard_vetoes
        and vetoes
        and len(bars) >= 25
        and n5 >= 10
    ):
        imp = (closes[-6] - closes[-16]) / max(1.0, closes[-16])
        cons_rng = (max(closes[-6:-1]) - min(closes[-6:-1])) / max(1.0, closes[-6])
        flag_dir = 0
        if imp >= 0.0018 and cons_rng <= 0.0015 and price > max(closes[-6:-1]):
            flag_dir = 1
        elif imp <= -0.0018 and cons_rng <= 0.0015 and price < min(closes[-6:-1]):
            flag_dir = -1
        eff_br_g = delta_breadth_dir if delta_breadth_dir else breadth_dir
        if (
            flag_dir
            and trend_5m == flag_dir
            and eff_br_g == flag_dir
            and ((flag_dir == 1 and rsi_now <= 73.0) or (flag_dir == -1 and rsi_now >= 27.0))
        ):
            proposed = flag_dir
            mode_tag = "G_FLAG_BRK"
            vetoes = final_gates(flag_dir, eff_br_g)
            eff_breadth_dir = eff_br_g

    if delta_breadth_detail:
        breadth_detail = f"{breadth_detail}; {delta_breadth_detail}"

    return dict(
        direction=0 if vetoes else proposed,
        proposed_direction=proposed,
        setup_type=mode_tag,
        regime=c.get("_regime", "mtf_5m_1m_tick"),
        primary_setup=primary_setup,
        primary_vetoes=primary_vetoes,
        features=dict(
            spot_live=ref_spot,
            atr_ratio=round(metrics["atr_ratio"], 4),
            intraday_crosses=metrics["crosses"],
            bar_close_1m=price,
            ema9=round(ema9, 2),
            ema21=round(ema21, 2),
            ema9_5m=round(ema9_5m, 2),
            ema21_5m=round(ema21_5m, 2),
            trend_eff_5m=round(eff_5m, 3),
            ema_sep_atr_5m=round(esep_5m, 3),
            rsi_1m=round(rsi_now, 2),
            roc_3m_pct=round(roc3 * 100, 4),
            tick_delta_pts=round(tick_delta, 2),
            tick_samples=len(ticks),
            live_breakout_5m=live_brk,
        ),
        signals=sig_map,
        confirmations=dict(
            bars_1m=1 if ups_1m > downs_1m and ups_1m >= 2 else -1 if downs_1m > ups_1m and downs_1m >= 2 else 0,
            bars_5m=trend_5m,
            ticks_s=tick_dir,
            breadth=eff_breadth_dir,
            delta_breadth=delta_breadth_dir,
            fast_tick_eligible=tick_eligible,
            spike_runner=bool(
                r and not vetoes and proposed and finite(vix["value"]) > r["spike_above_vix"]
                and eff_5m >= r["strong_efficiency"] and delta_breadth_dir == proposed
            ),
            options_positioning=pcr_dir,
        ),
        evidence_details=dict(
            mtf_5m=f"trend5={trend_5m}, eff5={eff_5m:.3f}, esep5={esep_5m:.3f} ({n5}x5m)",
            breadth=breadth_detail,
            options_positioning=pcr_detail,
            tick_window=f"delta={tick_delta:+.2f}pts over {len(ticks)} ticks",
        ),
        vetoes=list(dict.fromkeys(vetoes)),
        status="PRACTICE_FAST_SCALP_NOT_PROFIT_PROVEN",
    )


_DEFAULT_EVALUATE_FAST = evaluate_fast


class QuickPracticeEngine(PaperEngine):
    """Shared tick and minute decision engine for paper fills or verified broker fills."""

    def __init__(self, c: dict, folder: str | Path, broker=None, *, replay=False, strategy_benchmark=False):
        self.broker = broker
        self.streams = None
        self.live = broker is not None
        if replay and self.live:
            raise Blocked("Replay cannot use a live broker")
        if strategy_benchmark and not replay:
            raise Blocked("The historical strategy benchmark requires offline replay")
        self.strategy_benchmark = strategy_benchmark
        self.replay = replay
        other = "practice_state.json" if self.live else "live_state.json"
        if (Path(folder) / other).exists():
            raise Blocked("Live and practice wallets require separate run directories")
        super().__init__(c, folder, "live_state.json" if self.live else "practice_state.json")
        for key, val in dict(
            daily={},
            capital_halted=False,
            cooldown_until=None,
            last_loss_direction=None,
            direction_cooldown_until=None,
            dataset_source=None,
            last_decision=None,
            gap_warnings=0,
            sample_last_time=None,
            daily_profit_peak=0.0,
            daily_floor_active=False,
            daily_floor_halted=False,
            daily_floor=0.0,
            daily_loss_halted=False,
        ).items():
            self.s.setdefault(key, val)
        if self.s.get("strategy_benchmark", False) != strategy_benchmark and self.s["last_snapshot"]:
            raise Blocked("Replay risk policy differs from the saved wallet")
        if strategy_benchmark:
            self.s["strategy_benchmark"] = True
        self._staging = False
        self._events: list = []
        self._breadth_history: deque[tuple[datetime, dict[str, float]]] = deque(maxlen=40)
        self._metric_key, self._metrics = None, None
        self._base_c = copy.deepcopy(c)
        lv = c.get("low_vix_regime")
        if isinstance(lv, dict) and lv.get("enabled"):
            check_override(lv, PROFILE_KEYS | {"enabled"}, c)
            self._low_vix_c = {
                **self._base_c,
                **{k: v for k, v in lv.items() if k != "enabled"},
                "low_vix_regime": None,
            }
        else:
            self._low_vix_c = None

    def _bar_metrics(self, bars):
        key = tuple((b["timestamp"], b["high"], b["low"], b["close"], b.get("volume")) for b in bars)
        if key != self._metric_key:
            self._metrics = regime_metrics(bars, self._base_c.get("adaptive_routing"))
            self._metric_key = key
        return self._metrics

    def _select_regime_config(self, snap, now, metrics):
        base, pos = self._base_c, self.s.get("position")
        r = base.get("adaptive_routing")
        vix = (snap.get("vix") or {}).get("value")
        value = finite(vix) if vix is not None else 0.0
        if not r:
            low = self._low_vix_c and (
                pos.get("regime_profile") == "low_vix" if pos else value < base["vix_min"]
            )
            return {**(self._low_vix_c if low else base), "_regime": "low_vix" if low else "normal"}
        name = pos.get("regime_profile", "normal") if pos else profile_name(base, value, metrics)
        today = now.date().isoformat()
        expiry = (
            pos.get("expiry")
            if pos
            else next((o["expiry"] for o in snap["options"] if o.get("expiry") == today), None)
        )
        entry_vix = pos.get("entry_vix", value) if pos else value
        setup = (pos or {}).get("setup")
        if pos and pos.get("tick_risk"):
            setup = "FAST_TICK_BREAKOUT"
        profile = effective_profile(base, name, metrics, expiry, now, setup, entry_vix)
        profile["_low_risk_reference"] = entry_vix < r.get("normal_min_vix", base["vix_min"])
        profile["_ultra_risk_reference"] = entry_vix < base["low_vix_regime"]["vix_min"]
        profile["_spot_fresh"] = _fast_fresh(
            (snap.get("spot_live") or {}).get("timestamp"),
            now,
            base["quote_max_age_seconds"],
            base["quote_clock_skew_seconds"],
        )
        profile["_spot"] = (snap.get("spot_live") or {}).get("ltp") or snap["bars"][-1]["close"]
        profile["_regime"] = name
        profile["_expiry_today"] = expiry == today and r["expiry_overlay"]["enabled"]
        if name == "ultra_low" or profile["_ultra_risk_reference"]:
            profile["_conviction_min"] = r["ultra_low"]["trend_efficiency_min"]
        return profile

    def _apply_tick_risk(self, setup):
        if self.c.get("adaptive_routing") and setup == "FAST_TICK_BREAKOUT":
            for key, value in self.c["adaptive_routing"]["tick"].items():
                if key == "stop_fraction" and self.c.get("_high_vix_spike"):
                    continue
                self.c[key] = min(self.c[key], value)

    def save(self):
        if not self._staging:
            super().save()

    def log(self, kind, now, **data):
        if self._staging:
            self._events.append((kind, now, data))
        else:
            super().log(kind, now, **data)

    def _entry_option_ok(self, option, now):
        if self.c.get("_regime") == "ultra_low" or self.c.get("_ultra_risk_reference"):
            strike, spot = finite(option["strike"]), finite(self.c["_spot"])
            if (option["kind"] == "CE" and strike >= spot) or (option["kind"] == "PE" and strike <= spot):
                return False
        if self.c.get("_expiry_today") and option.get("expiry") != now.date().isoformat():
            return False
        return _fast_option_ok(option, now, self.c)

    def _chased(self, pending, option, report):
        c = self.c
        if not c.get("max_tick_chase_fraction") or "FAST_TICK_BREAKOUT" not in (
            pending.get("setup"),
            report["setup_type"],
        ):
            return False
        if not c.get("_spot_fresh", True) or not pending.get("ask") or not pending.get("spot"):
            return True
        premium_limit = pending["ask"] * (1 + c["max_tick_chase_fraction"])
        spot_move = pending["direction"] * (report["features"]["spot_live"] - pending["spot"])
        return (
            finite(option["ask"]) > premium_limit
            or spot_move > pending["spot"] * c["max_tick_spot_chase_fraction"]
        )

    def effective_risk_limits(self) -> tuple[float, float, float]:
        """Scale risk caps proportionally to wallet equity when dynamic_risk_scaling is enabled."""
        c, s = self.c, self.s
        planned = c["planned_risk"] if self.strategy_benchmark else min(c["planned_risk"], self._base_c["planned_risk"])
        if not c.get("dynamic_risk_scaling", True):
            return float(planned), float(c["daily_loss_limit"]), float(c["daily_profit_lock"])
        init_w = max(1.0, float(c["initial_wallet"]))
        cash = s["cash"] if self.strategy_benchmark else self.risk_cash()
        cash_scale = max(0.0, cash) / init_w
        if not self.strategy_benchmark:
            cash_scale = min(1.0, cash_scale)
        day_scale = max(0.0, float(s["day_start"])) / init_w
        return (
            float(planned) * cash_scale,
            float(c["daily_loss_limit"]) * min(1.0, day_scale),
            float(c["daily_profit_lock"]) * day_scale,
        )

    def risk_cash(self):
        cash = self.s["cash"]
        if self.live:
            cash -= self.broker.charge_gap
            if self.broker.available_cash is not None:
                cash = min(cash, self.broker.available_cash)
        return cash

    def update_equity(self, equity):
        s = self.s
        s["equity"] = equity
        s["peak_equity"] = max(s["peak_equity"], equity)
        s["max_drawdown"] = max(s["max_drawdown"], s["peak_equity"] - equity)
        return equity

    def _track_daily_floor(self, equity):
        s, c = self.s, self.c
        floor = c.get("profit_floor")
        if not floor or not floor["enabled"]:
            return
        net = equity - s["day_start"]
        s["daily_profit_peak"] = max(s["daily_profit_peak"], net)
        p = s["position"]
        realized = self.risk_cash() - s["day_start"]
        if p:
            realized += p["quantity"] * p["entry"] + p.get("remaining_entry_fees", c["fee_per_side"])
        if realized >= floor["activation_inr"] * s["day_start"] / c["initial_wallet"]:
            s["daily_floor_active"] = True
        if s["daily_floor_active"]:
            s["daily_floor"] = max(s["daily_floor"], floor["retain_fraction"] * s["daily_profit_peak"])
            if net <= s["daily_floor"]:
                s["daily_floor_halted"] = True
                s["pending"] = None

    def budget(self, option, *, spike_runner=False):
        c, s = self.c, self.s
        entry = finite(option["ask"]) * (1.0 + c["slippage_fraction"])
        lot = int(option["lot"])
        if entry <= 0 or lot <= 0:
            return 0, entry
        stop_fill_est = max(0.05, entry * (1.0 - c["stop_fraction"]) * (1.0 - c["slippage_fraction"]))
        original_stop_risk = max(0.05, entry - stop_fill_est)
        fees = 2.0 * c["fee_per_side"]
        spike = c.get("_regime") == "spike"
        if self.strategy_benchmark:
            # Frozen 6dad60e replay uses the original slipped stop and wallet scaling.
            planned, daily, _ = self.effective_risk_limits()
            cash = s["cash"]
            max_deployable = min(cash - c["capital_floor"] - c["safety_buffer"],
                                 cash * c["max_premium_loss_fraction"], cash)
            risk_budget = min(planned, daily, daily + cash - s["day_start"])
            if spike:
                risk_budget = min(risk_budget, c["planned_risk"])
            if s.get("daily_floor_active"):
                risk_budget = min(risk_budget, cash - s["day_start"] - s["daily_floor"])
            lots = min(math.floor((max_deployable - fees) / (entry * lot)),
                       math.floor((risk_budget - fees) / (original_stop_risk * lot)))
        else:
            if self.live and self.broker.available_cash is None:
                return 0, entry
            max_deployable, risk_budget = entry_risk_budgets(
                self._base_c, s, self.risk_cash(), planned_risk=c["planned_risk"],
                premium_fraction=c["max_premium_loss_fraction"],
            )
            fraction = stressed_stop_fraction(c, c["stop_fraction"])
            lots = affordable_lots(entry, lot, fees, max_deployable, risk_budget, fraction)
        cap_lots = int(c["max_lots"])
        if s.get("daily_floor_active"):
            cap_lots = min(cap_lots, c["profit_floor"]["max_lots"])
        if c.get("loss_streak_single_lot") and s.get("loss_streak", 0) >= 1:
            cap_lots = min(cap_lots, int(c.get("loss_streak_lot_cap", 1)))
        if spike:
            cap_lots = min(cap_lots, self._base_c["max_lots"])
        if spike and not (c.get("_high_vix_spike") and spike_runner):
            cap_lots = min(cap_lots, c["adaptive_routing"].get("spike_unconfirmed_max_lots", 1))
            base = self._low_vix_c if c["_low_risk_reference"] else self._base_c
            if c.get("_ultra_risk_reference"):
                base = {**base, **c["adaptive_routing"]["ultra_low"]}
            base_unit = max(
                0.05, entry - max(0.05, entry * (1 - base["stop_fraction"]) * (1 - c["slippage_fraction"]))
            )
            base_cap = (
                min(base["max_lots"], base["loss_streak_lot_cap"])
                if s["loss_streak"] and base["loss_streak_single_lot"]
                else base["max_lots"]
            )
            # Preserve the original comparison of the widened spike stop with its reference stop.
            lots_by_cash = math.floor((float(max_deployable) - fees) / (entry * lot))
            base_lots_by_risk = math.floor((float(risk_budget) - fees) / (base_unit * lot))
            base_lots = max(0, min(base_cap, lots_by_cash, base_lots_by_risk))
            lots = min(
                lots,
                math.floor((base_unit * base_lots + 1e-9) / original_stop_risk),
            )
        lots = max(0, min(cap_lots, lots))
        if self.live:
            try:
                child = self.broker.freeze_cap(option) // lot
            except Blocked:
                return 0, entry
            while lots > child:
                child_fees = fees * math.ceil(lots / child)
                if lots <= affordable_lots(entry, lot, child_fees, max_deployable, risk_budget, fraction):
                    break
                lots -= 1
        return lots * lot, entry

    def _post_close(self, pos_dir, now, chop_stop):
        if chop_stop:
            self.s["chop_cooldown_until"] = (
                now + timedelta(minutes=self._base_c["adaptive_routing"]["chop_cooldown_minutes"])
            ).isoformat()
        self.s["cooldown_until"] = (now + timedelta(minutes=self._base_c["cooldown_minutes"])).isoformat()
        if self.s["trades"][-1]["net_pnl"] < 0:
            self.s["last_loss_direction"] = pos_dir
            self.s["direction_cooldown_until"] = (
                now + timedelta(minutes=self._base_c["direction_cooldown_minutes"])
            ).isoformat()

    def _record_entry(self, ctx, entry, qty, fees, tags):
        s = self.s
        p = dict(
            ctx["contract"],
            quantity=qty,
            original_quantity=qty,
            entry=entry,
            entered=ctx["time"],
            high=entry,
            stop=entry * (1 - ctx["stop_fraction"]),
            target=entry * (1 + ctx["target_fraction"]),
            entry_fees=fees,
            remaining_entry_fees=fees,
            entry_tags=tags,
            max_hold_minutes=ctx.get("max_hold_minutes", self.c["max_hold_minutes"]),
            regime_profile=ctx["regime"],
            setup=ctx["setup"],
            tick_risk=ctx.get("tick_risk", False),
            entry_vix=ctx["vix"],
        )
        s["cash"] -= entry * qty + fees
        s["position"] = p
        if self.streams:
            self.streams.watch_position(p["key"])
        s["trades_today"] += 1
        self.log(
            "LIVE_ENTRY" if self.live else "PAPER_ENTRY",
            stamp(ctx["time"]),
            key=p["key"],
            strike=p["strike"],
            option_kind=p["kind"],
            quantity=qty,
            entry=round(entry, 2),
            setup=p["setup"],
            regime=p["regime_profile"],
            vix=p["entry_vix"],
        )

    def _enter(self, option, qty, price, now, snap, report, pending, *, spike_runner=False):
        c = self.c
        contract = {
            k: option.get(k)
            for k in ("key", "kind", "strike", "expiry", "lot", "tick_size", "freeze_quantity", "underlying")
        }
        ctx = dict(
            time=now.isoformat(),
            contract=contract,
            setup=report["setup_type"],
            tick_risk="FAST_TICK_BREAKOUT" in (pending.get("setup"), report["setup_type"]),
            regime=c["_regime"],
            vix=snap["vix"]["value"],
            stop_fraction=c["stop_fraction"],
            target_fraction=c["target_fraction"],
            buy_ceiling=price, mark_bid=option["bid"],
            premium_fraction=c["max_premium_loss_fraction"],
            planned_risk=c["planned_risk"],
            max_hold_minutes=c["max_hold_minutes"],
            signal_created=pending["created"],
            entry_end_clock=c["entry_end_clock"],
        )
        if c["_regime"] == "normal" and self._metrics and self._metrics["trend"] != report["direction"]:
            ctx["target_fraction"] = self._base_c["target_fraction"]
        if c.get("_high_vix_spike") and spike_runner:
            ctx["target_fraction"] = c["adaptive_routing"]["expanded_target_fraction"]
        if self.live:
            if "FAST_TICK_BREAKOUT" in (pending.get("setup"), report["setup_type"]):
                ctx["buy_ceiling"] = min(price, pending["ask"] * (1 + c["max_tick_chase_fraction"]))
            return self._execute_live("BUY", option, qty, ctx)
        self._record_entry(ctx, price, qty, c["fee_per_side"], [])
        reason = self.mark_position(ctx["mark_bid"], now, snap=snap, metrics=self._metrics)
        if reason:
            self.close(ctx["mark_bid"], now, reason)
        return True

    def close(self, price, now, reason, *, offsets_buy=None, unavailable_exit_quote=False):
        p = self.s["position"]
        if self.live and reason not in MANDATORY_EXITS:
            reason = self._mandatory_exit_without_mark(now) or reason
        pdir = 1 if p["kind"] == "CE" else -1
        chop_stop = p.get("regime_profile") == "chop" and reason in ("STOP", "BREAKEVEN_STOP", "TRAIL_STOP")
        if self.live:
            p["exit_pending_reason"] = reason
            ctx = dict(time=now.isoformat(), reason=reason, chop_stop=chop_stop)
            if offsets_buy:
                ctx["offsets_buy"] = offsets_buy
            if unavailable_exit_quote:
                ctx["unavailable_exit_quote"] = True
            already_protected = p.get("retry_exit_at_market") or unavailable_exit_quote
            filled = self._execute_live("SELL", p, p["quantity"], ctx)
            if not filled and not already_protected and reason in MANDATORY_EXITS and p.get("retry_exit_at_market"):
                # Terminal unfilled LIMIT. The new sale rechecks the broker net and has its own journal.
                return self._execute_live("SELL", p, p["quantity"], ctx)
            return filled
        super().close(price, now, reason)
        self.s["trades"][-1].update(
            setup=p.get("setup"),
            regime=p.get("regime_profile"),
            entry_vix=p.get("entry_vix"),
            entry_fees=self.c["fee_per_side"],
            exit_fees=self.c["fee_per_side"],
        )
        self._post_close(pdir, now, chop_stop)

    def _execute_live(self, side, option, qty, ctx):
        # Persist the wallet *before* the broker's durable write-ahead intent and any external side effect.
        PaperEngine.save(self)
        intent = self.broker.execute(side, option, qty, self.s["position"], ctx)
        self._apply_verified(intent)
        return bool(intent["filled"])

    def _apply_verified(self, intent):
        s = self.s
        ctx = dict(intent["context"])
        if intent.get("fill_time"):
            ctx["time"] = intent["fill_time"]
        progress = s.setdefault("live_progress", {})
        booked = progress.get(intent["id"])
        if s.get("last_live_intent") == intent["id"] and booked is None:
            last = s.get("last_live_booking") or intent.get("booking_before_recovery")
            if last is None or (last["quantity"], last["value"], last["fees"]) == (
                intent["filled"], intent["value"], intent["fees"]
            ):
                self.broker.acknowledge(intent)
                return
            # A late tagged fill can supersede inferred absence between the wallet save and ack.
            booked = last
        if booked is None:
            booked = dict(id=intent["id"], quantity=0, value=0.0, fees=0.0)
        buy = intent["side"] == "BUY"
        expected = intent["before"] + (booked["quantity"] if buy else -booked["quantity"])
        expected -= self.broker.offset_quantity(intent)
        if booked["id"] != intent["id"] or (s["position"] or {}).get("quantity", 0) != expected:
            raise ReconciliationError("Live wallet disagrees with durable order progress")
        total = intent["filled"]
        value = intent["value"]
        qty, cost = total - booked["quantity"], value - booked["value"]
        fees = intent["fees"] - booked["fees"]
        if qty < 0:
            raise ReconciliationError("Verified fill quantity regressed")
        tags = [p["tag"] for p in intent["parts"] if p.get("filled")]
        provisional = any(
            part.get("filled")
            and (not part.get("fills") or any(f["provisional"] for f in part["fills"].values()))
            for part in intent["parts"]
        )
        p = s["position"]
        if buy and not p and not qty and fees:
            trade = next((t for t in reversed(s["trades"]) if t.get("entry_order_ref") == intent["id"]), None)
            if not trade:
                raise ReconciliationError("Missing closed trade for verified fee adjustment")
            s["cash"] -= fees
            trade["entry_fees"] += fees
            trade["charges"] += fees
            trade["net_pnl"] = round(trade["net_pnl"] - fees, 2)
        elif buy and (qty or fees):
            if not p:
                self._record_entry(ctx, cost / qty, qty, fees, tags)
                p = s["position"]
                if booked["quantity"]:
                    s["trades_today"] -= 1
            else:
                s["cash"] -= cost + fees
                original = p["original_quantity"]
                p["entry"] = (original * p["entry"] + cost) / (original + qty)
                p["original_quantity"] += qty
                p["quantity"] += qty
                p["entry_tags"] = tags
                p["entry_fees"] += fees
                p["remaining_entry_fees"] += fees
                p["stop"] = max(p["stop"], p["entry"] * (1 - ctx["stop_fraction"]))
                p["target"] = max(p["target"], p["entry"] * (1 + ctx["target_fraction"]))
            p["entry_order_ref"] = intent["id"]
            p["sell_fee_reserve"] = ctx.get("sell_fee_reserve", self.c["fee_per_side"])
            p["provisional_charges"] = provisional
        elif not buy and p:
            p["exit_value"] = p.get("exit_value", 0.0) + cost
            p["exit_fees"] = p.get("exit_fees", 0.0) + fees
            p["quantity"] -= qty
            p["remaining_entry_fees"] = p["entry_fees"] * p["quantity"] / p["original_quantity"]
            p["provisional_charges"] = p.get("provisional_charges", False) or provisional
            s["cash"] += cost - fees
            if not p["quantity"] and intent["complete"]:
                charges = p["entry_fees"] + p["exit_fees"]
                net = p["exit_value"] - p["original_quantity"] * p["entry"] - charges
                trade = dict(
                    key=p["key"],
                    entered=p["entered"],
                    exited=ctx["time"],
                    quantity=p["original_quantity"],
                    entry=p["entry"],
                    exit=p["exit_value"] / p["original_quantity"],
                    net_pnl=round(net, 2),
                    charges=charges,
                    provisional_charges=p["provisional_charges"],
                    entry_order_ref=p.get("entry_order_ref"),
                    reason=ctx["reason"],
                    setup=p["setup"],
                    regime=p["regime_profile"],
                    entry_vix=p["entry_vix"],
                    entry_fees=p["entry_fees"],
                    exit_fees=p["exit_fees"],
                )
                s["trades"].append(trade)
                s["position"] = None
                if self.streams:
                    self.streams.watch_position(None)
                s["loss_streak"] = s["loss_streak"] + 1 if net < 0 else 0
                self._post_close(1 if p["kind"] == "CE" else -1, stamp(ctx["time"]), ctx["chop_stop"])
                self.log("LIVE_EXIT", stamp(ctx["time"]), **trade)
        if intent["complete"]:
            if buy:
                s["pending"] = None
            elif s["position"] and any(
                not part.get("market") and part.get("filled", 0) < part["size"]
                and (part["ids"] or part.get("http_status") or part.get("nonacceptance_polls"))
                for part in intent["parts"]
            ):
                s["position"]["retry_exit_at_market"] = True
            s["last_live_intent"] = intent["id"]
            s["last_live_booking"] = dict(id=intent["id"], quantity=total, value=value, fees=intent["fees"])
            progress.pop(intent["id"], None)
        else:
            progress[intent["id"]] = dict(id=intent["id"], quantity=total, value=value, fees=intent["fees"])
        if qty or fees:
            self.broker.remember(intent)
            try:
                self.broker.refresh_funds()
            except (Blocked, KeyError, TypeError, ValueError) as exc:
                self.broker.available_cash = None
                self.broker.alert(f"Verified fill booked, funds refresh pending: {exc}")
        if not s["position"]:
            self.update_equity(self.risk_cash())
            self._track_daily_floor(s["equity"])
        # Mark the confirmed fill immediately using the executable dispatch bid, then a new broker bid.
        position = s["position"]
        if qty and position and position["quantity"]:
            now = stamp(ctx["time"])
            bid = next(
                (part["bid"] for part in reversed(intent["parts"]) if part.get("bid") and part.get("filled")),
                None,
            )
            bid = bid or ctx.get("mark_bid") or position["entry"]
            reason = self.mark_position(bid, now)
            if reason:
                position["exit_pending_reason"] = reason
        PaperEngine.save(self)
        if intent["complete"]:
            self.broker.acknowledge(intent)
        if qty and position and position["quantity"]:
            try:
                bid = self.broker.quote(position["key"], protect_spread=False)[0]
                now = self.broker.last_quote_time
                reason = self.mark_position(bid, now)
                if reason:
                    position["exit_pending_reason"] = reason
                PaperEngine.save(self)
                if buy and reason and intent["complete"] and not s.get("shutdown_reason"):
                    self.close(bid, now, reason)
            except (PendingExecution, ReconciliationError):
                raise
            except Blocked as exc:
                self.broker.alert(f"Awaiting a fresh post-fill mark: {exc}")
        if not intent["complete"]:
            raise PendingExecution(
                "Booked verified partial fills; outstanding children require reconciliation"
            )

    def _held_profile(self, position, now, metrics):
        if not self._base_c.get("adaptive_routing"):
            return self.c
        return effective_profile(
            self._base_c,
            position.get("regime_profile", "normal"),
            metrics,
            position.get("expiry"),
            now,
            "FAST_TICK_BREAKOUT" if position.get("tick_risk") else position.get("setup"),
            position.get("entry_vix"),
        )

    def _mandatory_exit_without_mark(self, now):
        """Clock deadlines and already-latched risk decisions survive unavailable depth."""
        s, p = self.s, self.s["position"]
        if s["capital_halted"] or s["daily_loss_halted"]:
            return "ACCOUNT_RISK_EXIT"
        if s["daily_floor_halted"]:
            return "DAILY_PROFIT_FLOOR"
        if now.strftime("%H:%M") >= self._base_c["force_exit_clock"]:
            return "FORCE_EXIT_CLOCK"
        if p.get("exit_pending_reason") in MANDATORY_EXITS:
            return p["exit_pending_reason"]
        metrics = self._metrics or {"efficiency": 0.0, "separation": 0.0, "trend": 0}
        c = self._held_profile(p, now, metrics)
        if (now - stamp(p["entered"])).total_seconds() >= self._hold_limit_seconds(p, c):
            return "MAX_HOLD_EXIT"
        return None

    @staticmethod
    def _hold_limit_seconds(p, c):
        return min(p.get("max_hold_minutes", c["max_hold_minutes"]), c["max_hold_minutes"]) * 60

    def mark_position(self, bid, now, *, snap=None, metrics=None):
        """Apply the complete held-position policy to one executable bid."""
        now = now.astimezone(IST)
        s, p = self.s, self.s["position"]
        if not p or not p["quantity"]:
            return None
        bid = finite(bid)
        if bid <= 0:
            raise Blocked("Position marking requires a positive bid")
        c = self.c
        routing = self._base_c.get("adaptive_routing")
        metrics = metrics or self._metrics or {"efficiency": 0.0, "separation": 0.0, "trend": 0}
        if routing and snap is None:
            c = self._held_profile(p, now, metrics)
        qty = p["quantity"]
        cash = self.risk_cash()
        exit_fee = c["fee_per_side"]
        if self.live:
            try:
                child_size = self.broker.freeze_cap(p)
            except Blocked:
                child_size = max(1, int(p.get("lot") or 1))
            exit_fee = math.ceil(qty / child_size) * p.get("sell_fee_reserve", exit_fee)
        equity = self.update_equity(cash + bid * (1 - c["slippage_fraction"]) * qty - exit_fee)
        self._track_daily_floor(equity)
        _, daily_limit, _ = self.effective_risk_limits()
        if equity <= c["capital_floor"] + c["safety_buffer"]:
            s["capital_halted"] = True
        if s["day_start"] - equity >= daily_limit:
            s["daily_loss_halted"] = True
        p["high"] = max(bid, p["high"])
        if s["daily_floor_active"]:
            floor_bid = (s["day_start"] + s["daily_floor"] - cash + exit_fee) / (
                qty * (1 - c["slippage_fraction"])
            )
            p["stop"] = max(p["stop"], floor_bid, p["high"] * (1 - c["profit_floor"]["tight_trail_fraction"]))
        if (
            routing
            and p.get("regime_profile") == "normal"
            and metrics["trend"] == (1 if p["kind"] == "CE" else -1)
            and strong_trend(routing, metrics)
        ):
            p["target"] = max(p["target"], p["entry"] * (1 + c["target_fraction"]))
        if p["high"] >= p["entry"] * (1 + c["breakeven_activation_fraction"]):
            p["stop"] = max(p["stop"], p["entry"] * (1 + c["breakeven_lock_fraction"]))
        if p["high"] >= p["entry"] * (1 + c["trail_activation_fraction"]):
            p["stop"] = max(p["stop"], p["high"] * (1 - c["trail_fraction"]))
        gain_peak = (p["high"] - p["entry"]) / p["entry"]
        for threshold, lock in c.get("step_trail_levels", []):
            if gain_peak >= threshold:
                p["stop"] = max(p["stop"], p["entry"] * (1 + lock))
        if s["capital_halted"] or s["daily_loss_halted"]:
            s["pending"] = None
            return "ACCOUNT_RISK_EXIT"
        if s["daily_floor_halted"]:
            return "DAILY_PROFIT_FLOOR"
        if now.strftime("%H:%M") >= c["force_exit_clock"]:
            return "FORCE_EXIT_CLOCK" if self.live or self.replay else "SESSION_OR_KILL"
        pending_exit = p.get("exit_pending_reason")
        if pending_exit and (not self.live or pending_exit in MANDATORY_EXITS):
            return pending_exit
        if bid <= p["stop"]:
            if p["stop"] > p["entry"] * (1 + c["breakeven_lock_fraction"] + 1e-5):
                return "TRAIL_STOP"
            return "BREAKEVEN_STOP" if p["stop"] >= p["entry"] else "STOP"
        if pending_exit:
            return pending_exit
        if bid >= p["target"]:
            return "TARGET"
        held_sec = (now - stamp(p["entered"])).total_seconds()
        vix = (snap.get("vix") or {}).get("value") if snap else p.get("entry_vix")
        stall = c.get("early_stall_exit") or (
            vix is not None and finite(vix) < c.get("early_stall_max_vix", 0)
        )
        if stall and held_sec >= 8 * 60:
            current = (bid - p["entry"]) / p["entry"]
            if held_sec >= c["stall_minutes"] * 60 and gain_peak < 0.035 and current <= -0.025:
                return "EARLY_STALL_EXIT"
            if snap and current <= -0.035:
                closes = [finite(b["close"]) for b in snap["bars"]]
                macd = _fast_macd_series(closes)
                hist = macd[-1] - ema(macd, 9)
                direction = 1 if p["kind"] == "CE" else -1
                if direction * (closes[-1] - ema(closes, 21)) < 0 and direction * hist < 0:
                    return "EARLY_STALL_EXIT"
        if held_sec >= self._hold_limit_seconds(p, c):
            return "MAX_HOLD_EXIT"
        if (self.folder / "STOP").exists():
            return "SESSION_OR_KILL"
        return None

    def mark_stream_ticks(self, now):
        pos = self.s["position"]
        if not self.streams or not pos or not pos["quantity"]:
            return
        for ts, bid, depth in self.streams.take_marks(pos["key"]):
            if stamp(pos["entered"]) <= ts <= now and depth >= pos["lot"]:
                reason = self.mark_position(bid, ts)
                if reason:
                    pos["exit_pending_reason"] = reason

    def protect_live_on_data_gap(self, now):
        p = self.s["position"]
        if not self.live or not p or not p["quantity"]:
            return
        self.mark_stream_ticks(now)
        self.save()
        try:
            bid = self.broker.quote(p["key"], protect_spread=False)[0]
        except ReconciliationError:
            raise
        except Blocked:
            reason = self._mandatory_exit_without_mark(now)
            if not reason:
                raise
            bid = None
        else:
            reason = self.mark_position(bid, now)
        if reason:
            p["exit_pending_reason"] = reason
        self.save()
        if not reason or self.broker.exit_path.exists():
            return
        offsets_buy = None
        if self.broker.path.exists():
            parent = json.loads(self.broker.path.read_text())
            if reason not in MANDATORY_EXITS:
                return
            if parent["side"] == "SELL":
                if not any(not part.get("market") for part in parent["parts"]):
                    return
                self.broker.cancel_owned()
                self._apply_verified(self.broker.resolve())
                if not self.s["position"]:
                    return
            else:
                self.broker.cancel_owned()
                if self.broker.positions().get(p["key"], 0) != p["quantity"]:
                    raise PendingExecution("Awaiting buy fills racing cancellation before protective sale")
                offsets_buy = parent["id"]
        self.close(bid, now, reason, offsets_buy=offsets_buy, unavailable_exit_quote=bid is None)

    def latch_shutdown(self, now, reason):
        s = self.s
        if (
            s.get("shutdown_reason") != reason
            or s.get("pending")
            or s.get("shutdown_day") != now.date().isoformat()
        ):
            s.update(shutdown_reason=reason, shutdown_day=now.date().isoformat(), pending=None)
            PaperEngine.save(self)

    def priority_square_off(self, now, reason, *, session_close=None):
        self.latch_shutdown(now, reason)
        broker = self.broker
        cancelling = broker.cancel_owned()
        if broker.exit_path.exists():
            self._apply_verified(broker.resolve(broker.exit_path))
        parent = None
        if broker.path.exists():
            try:
                self._apply_verified(broker.resolve())
            except PendingExecution:
                parent = json.loads(broker.path.read_text())
                if parent["side"] != "BUY" or not self.s["position"]:
                    raise
        position = self.s["position"]
        broker.reconcile(position, funds=False, pending_buy=parent)
        if position:
            # Keep reconciling broker square-off after the close. A new V3 order could become an AMO.
            if session_close and datetime.now(IST) >= session_close:
                raise PendingExecution("Market closed with unresolved exposure, monitoring broker square-off")
            if reason == "SESSION_OR_KILL":
                bid = broker.quote(position["key"], protect_spread=False)[0]
                risk = self.mark_position(bid, now)
                if risk in ("ACCOUNT_RISK_EXIT", "DAILY_PROFIT_FLOOR"):
                    reason = risk
                    self.latch_shutdown(now, reason)
            self.close(0.0, now, reason, offsets_buy=parent["id"] if parent else None)
        if cancelling or broker.path.exists() or broker.exit_path.exists():
            raise PendingExecution("Square-off is awaiting terminal child evidence")
        # Even a terminal sell ack cannot establish account flatness by itself.
        broker.reconcile(self.s["position"], funds=False)
        if not broker.flat_verified:
            raise PendingExecution("Square-off still has confirmed or unresolved exposure")

    def sync_live(self, force=False):
        if self.broker.exit_path.exists():
            self._apply_verified(self.broker.resolve(self.broker.exit_path))
            force = True
        if self.broker.path.exists():
            self._apply_verified(self.broker.resolve())
            force = True
        pos = self.s["position"]
        if pos and pos.get("retry_exit_at_market") and pos.get("exit_pending_reason") in MANDATORY_EXITS:
            self.close(None, datetime.now(IST), pos["exit_pending_reason"])
            force = True
        if (
            force
            or time.monotonic() - self.broker.last_sync >= self._base_c["execution"]["reconcile_seconds"]
        ):
            self.broker.reconcile(self.s["position"])
            if not self.s["day"] and not self.s["position"] and not self.s["trades"]:
                allocated = min(self.s["initial_wallet"], self.broker.available_cash)
                self.s.update(cash=allocated, equity=allocated, day_start=allocated, peak_equity=allocated)
            self.s["broker_risk"] = dict(
                cash=self.broker.available_cash,
                account_fo_charges=self.broker.day_charges,
                unreserved_charges=self.broker.charge_gap,
                time=datetime.now(IST).isoformat(),
            )
            self.settle_charges()
            PaperEngine.save(self)

    def settle_charges(self):
        s = self.s
        settled = s.setdefault("fee_settlements", {})
        try:
            result = self.broker.charge_settlement(settled)
        except (PendingExecution, ValueError, KeyError, TypeError) as error:
            # Broker funds and current-day reported charges already constrain entries.
            self.log("FEE_SETTLEMENT_PENDING", datetime.now(IST), error=str(error))
            return
        if not result:
            return
        day, change = result["day"], result["adjustment"]
        settled[day] = result
        s["cash"] += change
        s["equity"] += change
        if s.get("day") and s["day"] > day:
            s["day_start"] += change
        for session_date, row in s["daily"].items():
            if session_date >= day:
                row["end_equity"] += change
            if session_date > day:
                row["start_equity"] += change
        PaperEngine.save(self)
        self.log("BROKER_CHARGES_SETTLED", datetime.now(IST), **result)

    def _exit_bid(self, options, position, now):
        quote = options.get(position["key"])
        if not quote or not _fast_fresh(
            quote.get("quote_time"), now, self.c["quote_max_age_seconds"], self.c["quote_clock_skew_seconds"]
        ):
            raise Blocked("Open position has no fresh quote")
        bid = finite(quote.get("bid") or 0)
        minimum_depth = position["lot"] if self.live else position["quantity"]
        if bid <= 0 or finite(quote.get("bid_qty") or 0) < minimum_depth:
            raise Blocked("Open position lacks executable bid depth")
        return bid

    def step(self, snap: dict, now: datetime | None = None, *, session_end=False) -> dict:
        if session_end and not self.replay:
            raise Blocked("A recording boundary is valid only in replay")
        ts = stamp(snap["timestamp"])
        now = ts if self.replay else (now or datetime.now(IST))
        validate_fast_snapshot(snap, now, self._base_c)
        metrics = self._bar_metrics(snap["bars"])
        self.c = self._select_regime_config(snap, now, metrics)
        c, s = self.c, self.s
        if s["last_snapshot"] and ts <= stamp(s["last_snapshot"]):
            raise Blocked("Snapshot time must increase strictly")
        source = snap.get("source")
        if self.live and source != "upstox-fast-1m-v02":
            raise Blocked("Live execution requires an Upstox market snapshot")
        if self.strategy_benchmark and source != "synthetic-fast-test-only":
            raise Blocked("The historical strategy benchmark accepts synthetic snapshots only")
        if source not in ("upstox-fast-1m-v02", "synthetic-fast-test-only"):
            raise Blocked("Unsupported fast source schema")
        if s["dataset_source"] and source != s["dataset_source"]:
            raise Blocked("Cannot mix real-feed and synthetic fast runs")

        original = copy.deepcopy(s)
        self._staging = True
        self._events = []
        committed = False
        try:
            s["last_snapshot"] = snap["timestamp"]
            s["dataset_source"] = source
            day = ts.date().isoformat()
            clock = now.strftime("%H:%M")

            if s["day"] != day:
                if s["position"]:
                    raise Blocked("Overnight paper position requires reconciliation")
                s.update(
                    day=day,
                    day_start=s["cash"],
                    trades_today=0,
                    loss_streak=0,
                    pending=None,
                    last_loss_direction=None,
                    direction_cooldown_until=None,
                    chop_cooldown_until=None, chase_block=None,
                    daily_profit_peak=0., daily_floor_active=False, daily_floor_halted=False, daily_floor=0.,
                    daily_loss_halted=False,
                )

            if day not in s["daily"]:
                s["daily"][day] = dict(
                    date=day,
                    start_equity=s["equity"],
                    end_equity=s["equity"],
                    snapshots=0,
                    first_snapshot=snap["timestamp"],
                    last_snapshot=snap["timestamp"],
                    max_gap_seconds=0.0,
                )
            daily = s["daily"][day]
            if daily["snapshots"]:
                gap = (ts - stamp(daily["last_snapshot"])).total_seconds()
                daily["max_gap_seconds"] = max(daily["max_gap_seconds"], gap)
                if gap > c["snapshot_max_age_seconds"]:
                    s["gap_warnings"] += 1

            pending = s["pending"]
            if pending and (
                not pending.get("created")
                or (ts - stamp(pending["created"])).total_seconds() > c["pending_ttl_seconds"]
            ):
                s["pending"] = None

            options = {o["key"]: o for o in snap["options"]}

            # Evaluate protective exits FIRST on every snapshot
            p = s["position"]
            if p:
                self.mark_stream_ticks(now)
                try:
                    bid = self._exit_bid(options, p, now)
                except Blocked:
                    if not self.live:
                        raise
                    self.protect_live_on_data_gap(now)
                else:
                    reason = self.mark_position(bid, now, snap=snap, metrics=metrics)
                    if reason:
                        self.close(bid, now, reason)

            if not s["position"]:
                self._track_daily_floor(self.risk_cash())
            if s["daily_floor_active"]:
                c["_conviction_min"] = max(c.get("_conviction_min", 0.), c["profit_floor"]["conviction_efficiency"])
            try:
                if evaluate_fast is _DEFAULT_EVALUATE_FAST:
                    report = evaluate_fast(snap, c, breadth_history=self._breadth_history, metrics=metrics)
                else:
                    report = evaluate_fast(snap, c)
            except (Blocked, KeyError, ValueError, TypeError, ZeroDivisionError) as exc:
                report = dict(
                    direction=0,
                    proposed_direction=0,
                    setup_type="NONE",
                    regime="fast_1m_tick",
                    features={},
                    signals={},
                    confirmations={},
                    evidence_details={},
                    vetoes=["INVALID_ENTRY_EVIDENCE:" + type(exc).__name__],
                    status="PRACTICE_FAST_SCALP_NOT_PROFIT_PROVEN",
                )
            if self.live:
                report["status"] = "LIVE_SIGNAL_EVALUATION"
            s["last_decision"] = report
            direction = report["direction"]
            confirmations = report.get("confirmations", {})
            spike_runner = confirmations.get("spike_runner", False)
            if not s["position"]:
                self._apply_tick_risk(report["setup_type"])
            if s.get("chase_block") != [report["setup_type"], direction]:
                s["chase_block"] = None
            cooldown_reason = None
            if s["capital_halted"]:
                direction = 0
                cooldown_reason = "CAPITAL_FLOOR_HALT"
            elif s.get("chop_cooldown_until") and ts < stamp(s["chop_cooldown_until"]):
                direction = 0
                cooldown_reason = "CHOP_STOP_COOLDOWN"
            elif s["cooldown_until"] and ts < stamp(s["cooldown_until"]):
                direction = 0
                cooldown_reason = "SESSION_OR_COOLDOWN_OR_HALT"
            elif (
                direction
                and s.get("last_loss_direction") == direction
                and s.get("direction_cooldown_until")
                and ts < stamp(s["direction_cooldown_until"])
            ):
                direction = 0
                cooldown_reason = "SAME_DIRECTION_LOSS_COOLDOWN"

            equity = s["equity"] if s["position"] else self.update_equity(self.risk_cash())

            _, eff_daily_loss_limit, eff_daily_profit_lock = self.effective_risk_limits()
            halt_reason = None
            if self.live and (self.broker.entry_halt or not self.broker.entry_allowed()):
                halt_reason = "LIVE_ENTRY_HALT"
            elif s["capital_halted"] or equity <= c["capital_floor"] + c["safety_buffer"]:
                halt_reason = "CAPITAL_FLOOR_HALT"
            elif s["daily_loss_halted"] or s["day_start"] - equity >= eff_daily_loss_limit:
                halt_reason = "DAILY_LOSS_HALT"
            elif s["daily_floor_halted"]:
                halt_reason = "DAILY_PROFIT_FLOOR"
            elif not (c.get("profit_floor") or {}).get("enabled") and s["cash"] - s["day_start"] >= eff_daily_profit_lock:
                halt_reason = "DAILY_PROFIT_LOCK"
            elif s["trades_today"] >= c["max_trades_day"]:
                halt_reason = "MAX_TRADES_DAY"
            elif s["loss_streak"] >= c["max_loss_streak"]:
                halt_reason = "MAX_LOSS_STREAK_HALT"
            elif (self.folder / "STOP").exists() or day in c["blackout_dates"] or not (c["entry_start_clock"] <= clock < c["entry_end_clock"]):
                halt_reason = "SESSION_OR_COOLDOWN_OR_HALT"
            halted = halt_reason is not None
            if halted:
                s["pending"] = None

            # Two-step causal fill: queue on T, verify and fill on T+1 (~2.5s later)
            pending = s["pending"]
            entered_now = False
            if pending and pending.get("setup") == "FAST_TICK_BREAKOUT" and not confirmations.get("fast_tick_eligible"):
                pending = s["pending"] = None
            if pending and not s["position"] and not halted:
                s["pending"] = None
                o = options.get(pending["key"])
                if o and direction == pending["direction"] and self._chased(pending, o, report):
                    s["chase_block"] = [report["setup_type"], direction]
                    cooldown_reason = "FAST_TICK_CHASE_ABORT"
                    self.log("CHASE_ABORT", now, key=o["key"], proposal_ask=pending.get("ask"), current_ask=o["ask"])
                elif o and direction == pending["direction"] and self._entry_option_ok(o, now):
                    self._apply_tick_risk(pending.get("setup"))
                    qty, entry = self.budget(o, spike_runner=spike_runner)
                    if qty and min(o["ask_qty"], o["bid_qty"]) >= qty:
                        entered_now = self._enter(o, qty, entry, now, snap, report, pending, spike_runner=spike_runner)

            # Evaluate new candidate setup on EVERY live tick/bar when flat!
            reason = "IN_POSITION" if s["position"] else (cooldown_reason or "NO_FAST_SETUP")
            if report["setup_type"] == "FAST_TICK_BREAKOUT" and not c.get("_spot_fresh", True):
                direction = 0
                reason = "STALE_TICK_PROPOSAL_SPOT"
            if direction and not s["position"] and not halted and not entered_now and not s.get("chase_block"):
                kind = "CE" if direction == 1 else "PE"
                candidates = [o for o in options.values() if o["kind"] == kind and self._entry_option_ok(o, now)]
                target_delta = float(c.get("target_delta", 0.58))
                candidates.sort(key=lambda o: abs(abs(o["greeks"]["delta"]) - target_delta))
                reason = "RISK_OR_GREEKS_OR_LIQUIDITY_VETO"
                for o in candidates:
                    qty, _ = self.budget(o, spike_runner=spike_runner)
                    if qty:
                        s["pending"] = dict(key=o["key"], direction=direction, created=snap["timestamp"],
                                            setup=report["setup_type"], ask=o["ask"], spot=report["features"]["spot_live"])
                        reason = f"SIGNAL_PENDING_{kind}"
                        break
            elif halted and not s["position"]:
                reason = halt_reason or "SESSION_OR_COOLDOWN_OR_HALT"

            bar_ts = snap["bars"][-1]["timestamp"]
            if bar_ts != s["last_bar"] or entered_now or reason.startswith("SIGNAL_PENDING"):
                s["last_bar"] = bar_ts
                self.log("FAST_DECISION", now, reason=reason, report=report)

            if equity <= c["capital_floor"] + c["safety_buffer"]:
                s["capital_halted"] = True
                s["pending"] = None
            if (s["cooldown_until"] and ts < stamp(s["cooldown_until"])) or cooldown_reason == "SAME_DIRECTION_LOSS_COOLDOWN":
                s["pending"] = None

            if session_end:
                # Process the last frame normally before flattening. An EOF cannot move its quote to 15:15.
                s["pending"] = None
                if s["position"]:
                    self.close(self._exit_bid(options, s["position"], ts), ts, "REPLAY_SESSION_END")
            if not s["position"]:
                self.update_equity(self.risk_cash())
            self._track_daily_floor(s["equity"])
            daily.update(end_equity=s["equity"], last_snapshot=snap["timestamp"], snapshots=daily["snapshots"] + 1)
            s["sample_last_time"] = snap["timestamp"]

            self._staging = False
            self.save()
            committed = True
            for kind, etime, edata in self._events:
                super().log(kind, etime, **edata)
            return self.summary()
        except Exception:
            if not committed:
                self.s = json.loads(self.path.read_text()) if self.live and self.path.exists() else original
            raise
        finally:
            self._staging = False
            self._events = []

    def summary(self):
        result = super().summary()
        result.update(
            mode="LIVE" if self.live else "PRACTICE",
            engine_version=self.c["engine_version"],
            timeframe=self.c["timeframe"],
            source=self.s.get("dataset_source"),
            capital_halted=self.s.get("capital_halted", False),
            daily_profit_peak=round(self.s["daily_profit_peak"], 2), daily_floor=round(self.s["daily_floor"], 2),
            daily_floor_active=self.s["daily_floor_active"], daily_floor_halted=self.s["daily_floor_halted"],
            cooldown_until=self.s.get("cooldown_until"),
            gap_warnings=self.s.get("gap_warnings", 0),
            last_decision=self.s.get("last_decision"),
            warning="Intraday fill charges may be provisional until settlement" if self.live else "Paper fills with estimated fees",
        )
        if self.live:
            result.update(flat_verified=self.broker.flat_verified and not self.s["position"],
                          unresolved_buy_intent=self.broker.unresolved_buy_intent,
                          broker_risk=self.s.get("broker_risk"), entry_halt=self.broker.entry_halt,
                          broker_exposure=self.broker.exposure,
                          fees="Verified fill charges where reported, otherwise broker quote reserve; account F&O charges reconciled separately")
        if self.replay:
            result["risk_policy"] = "historical_strategy_benchmark" if self.strategy_benchmark else "production_stressed_stop"
        return result

    def reports(self):
        daily_rows = []
        for day, d in sorted(self.s["daily"].items()):
            trades = [t for t in self.s["trades"] if stamp(t["exited"]).date().isoformat() == day]
            entry_fees = sum(
                t.get("entry_fees", self.c["fee_per_side"]) for t in self.s["trades"] if stamp(t["entered"]).date().isoformat() == day
            )
            p = self.s["position"]
            if p and stamp(p["entered"]).date().isoformat() == day:
                entry_fees += p.get("entry_fees", self.c["fee_per_side"])
            exit_fees = sum(t.get("exit_fees",self.c["fee_per_side"]) for t in trades)
            if p and stamp(p["entered"]).date().isoformat() == day:
                exit_fees += p.get("exit_fees",0.)
            daily_rows.append(
                dict(
                    date=day,
                    start_equity=round(d["start_equity"], 2),
                    closed_trades=len(trades),
                    wins=sum(t["net_pnl"] > 0 for t in trades),
                    losses=sum(t["net_pnl"] < 0 for t in trades),
                    net_pnl=round(d["end_equity"] - d["start_equity"], 2),
                    booked_estimated_charges=round(entry_fees + exit_fees, 2),
                    end_equity=round(d["end_equity"], 2),
                    snapshots=d["snapshots"],
                    first_snapshot=d["first_snapshot"],
                    last_snapshot=d["last_snapshot"],
                    max_gap_seconds=round(d["max_gap_seconds"], 3),
                    source=self.s["dataset_source"],
                    scope="Fast 1m+tick snapshots with estimated exit costs in open-position equity",
                )
            )
        if self.live:
            for row in daily_rows:
                settlement = self.s.get("fee_settlements", {}).get(row["date"], {})
                row["settled_fo_charges"] = settlement.get("actual")
                row["settlement_adjustment"] = settlement.get("adjustment")
        if daily_rows:
            with (self.folder / "daily_pnl.csv").open("w", newline="", encoding="utf8") as f:
                w = csv.DictWriter(f, fieldnames=list(daily_rows[0]))
                w.writeheader()
                w.writerows(daily_rows)
        with (self.folder / "trades.csv").open("w", newline="", encoding="utf8") as f:
            fields = ["key", "entered", "exited", "quantity", "entry", "exit", "net_pnl", "charges", "reason"]
            fields += ["setup","regime","entry_vix","entry_fees","exit_fees"]
            if self.live:
                fields += ["provisional_charges", "entry_order_ref"]
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            w.writerows(self.s["trades"])
        summary = self.summary()
        summary["observed_days"] = len(daily_rows)
        summary["net_pnl_reconciliation_error"] = round(sum(r["net_pnl"] for r in daily_rows) - summary["net_pnl"], 2)
        summary["coverage_note"] = "Fast 1-minute and sub-minute ticks with " + ("verified broker fills." if self.live else "paper fills.")
        atomic(self.folder / "summary.json", summary)
        return summary
