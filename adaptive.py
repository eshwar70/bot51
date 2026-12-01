"""Causal regime measurements and portfolio overlays for the fast engine."""

from datetime import datetime
from math import isfinite

from core import Blocked, IST, ema, finite, stamp


def regime_metrics(bars, cfg):
    """Use exactly the original completed 5m buckets and trend arithmetic."""
    grouped = {}
    for bar in bars:
        t = stamp(bar["timestamp"])
        grouped.setdefault((t.date(), (t.hour * 60 + t.minute) // 5), []).append(bar)
    five = [
        (
            key[0],
            max(finite(x["high"]) for x in bs),
            min(finite(x["low"]) for x in bs),
            finite(bs[-1]["close"]),
        )
        for key, bs in sorted(grouped.items())
        if len(bs) == 5
    ]
    last = finite(bars[-1]["close"])
    m = dict(
        count=len(five),
        trend=0,
        fast_trend=0,
        ema9=last,
        ema21=last,
        efficiency=0.0,
        separation=0.0,
        fast_separation=0.0,
        atr_ratio=0.0,
        crosses=0,
    )
    if len(five) >= 10:
        prices = [b[3] for b in five]
        e5, e9, e13, e21 = [ema(prices, min(n, len(prices))) for n in (5, 9, 13, 21)]
        changes = [abs(v - u) for u, v in zip(prices, prices[1:])]
        span = min(12, len(changes))
        distance = sum(changes[-span:])
        tr = [max(b[1] - b[2], abs(b[1] - a[3]), abs(b[2] - a[3])) for a, b in zip(five, five[1:])]
        atr = sum(tr[-14:]) / len(tr[-14:])
        m.update(
            ema9=e9,
            ema21=e21,
            trend=int(prices[-1] > e9 > e21) - int(prices[-1] < e9 < e21),
            fast_trend=int(prices[-1] > e5 > e13) - int(prices[-1] < e5 < e13),
            efficiency=abs(prices[-1] - prices[-1 - span]) / distance if distance > 1e-9 else 0.0,
            separation=abs(e9 - e21) / atr if atr else 0.0,
            fast_separation=abs(e5 - e13) / atr if atr else 0.0,
        )
        if cfg:
            # Ignore overnight jumps, and exclude the recent range from its own reference.
            regular = [(b[0], v) for v, a, b in zip(tr, five, five[1:]) if a[0] == b[0]]
            n, k = cfg["atr_recent_bars"], cfg["atr_baseline_bars"]
            today = stamp(bars[-1]["timestamp"]).date()
            if len(regular) >= n + k and regular[-n][0] == today:
                ref = sum(value for _, value in regular[-n - k : -n]) / k
                m["atr_ratio"] = sum(value for _, value in regular[-n:]) / n / ref if ref > 0 else 0.0
    if cfg:
        session = [b for b in bars if b["timestamp"][:10] == bars[-1]["timestamp"][:10]]
        # Nifty index bars often have zero volume. Always measure EMA crossings; use VWAP when available.
        numerator = volume = 0.0
        e = finite(session[0]["close"])
        previous = [0, 0]
        crossings = []
        for b in session:
            price = finite(b["close"])
            e += (price - e) * 2 / (cfg["cross_ema_period"] + 1)
            v = max(0.0, finite(b.get("volume") or 0.0))
            volume += v
            numerator += v * (finite(b["high"]) + finite(b["low"]) + price) / 3
            crossed = False
            for i, level in enumerate((e, numerator / volume if volume else price)):
                sign = int(price > level) - int(price < level)
                if sign:
                    crossed |= previous[i] == -sign
                    previous[i] = sign
            crossings.append(crossed)
        m["crosses"] = sum(crossings[-cfg["cross_lookback_bars"] :])
    return m


def profile_name(base, vix, m):
    r = base["adaptive_routing"]
    if vix > r["spike_above_vix"] or m["atr_ratio"] > r["spike_atr_ratio"]:
        return "spike"
    if vix < base["low_vix_regime"]["vix_min"]:
        return "ultra_low"
    if m["efficiency"] < r["chop_below_efficiency"] and m["crosses"] >= r["chop_min_crosses"]:
        return "chop"
    return "low_vix" if vix < r.get("normal_min_vix", base["vix_min"]) else "normal"


def strong_trend(r, m):
    return m["efficiency"] >= r["strong_efficiency"] and m["separation"] >= r["strong_separation"]


# Account ceilings are never profile controls.
PROFILE_KEYS = frozenset(
    """
    vix_min trend_efficiency_min target_delta delta_max max_lots max_trades_day stop_fraction
    target_fraction breakeven_activation_fraction breakeven_lock_fraction trail_activation_fraction
    trail_fraction early_stall_exit planned_risk max_hold_minutes entry_end_clock
    max_premium_loss_fraction stall_minutes lunch_shield_enabled step_trail_levels
""".split()
)
EXPIRY_KEYS = {
    "enabled",
    "start_clock",
    "tighten_clock",
    "target_delta",
    "max_hold_minutes",
    "entry_end_clock",
    "step_trail_levels",
}
TICK_KEYS = {"stop_fraction", "breakeven_activation_fraction"}


def check_override(section, allowed, base):
    extra = set(section) - allowed
    if extra:
        raise Blocked("Unsupported regime override: " + ", ".join(sorted(extra)))
    if "max_premium_loss_fraction" in section:
        if (
            not 0
            < finite(section["max_premium_loss_fraction"])
            <= min(0.45, base["max_premium_loss_fraction"])
        ):
            raise Blocked("Regime exceeds account premium ceiling")


def effective_profile(base, name, m, expiry, now, setup=None, entry_vix=None):
    r = base["adaptive_routing"]
    now = now.astimezone(IST)
    if not 0 < finite(base["max_premium_loss_fraction"]) <= 0.45:
        raise Blocked("Account premium ceiling exceeds 45%")
    profile = dict(base)
    check_override(base["low_vix_regime"], PROFILE_KEYS | {"enabled"}, base)
    for section in ("ultra_low", "spike", "chop"):
        check_override(r[section], PROFILE_KEYS, base)
    check_override(r["tick"], TICK_KEYS, base)
    check_override(r["expiry_overlay"], EXPIRY_KEYS, base)
    normal_min = r.get("normal_min_vix", base["vix_min"])
    if name in ("low_vix", "ultra_low") or (entry_vix is not None and entry_vix < normal_min):
        profile.update({k: v for k, v in base["low_vix_regime"].items() if k != "enabled"})
    if name == "spike" and entry_vix is not None and entry_vix < base["low_vix_regime"]["vix_min"]:
        profile.update(r["ultra_low"])
    if name in ("ultra_low", "spike", "chop"):
        profile.update(r[name])
    if name == "spike":
        profile["planned_risk"] = min(base["planned_risk"], profile["planned_risk"])
    # Nested profile thresholds must never lower the account's entry floor.
    profile["vix_min"] = base["vix_min"]
    high_vix = name == "spike" and entry_vix is not None and entry_vix > r["spike_above_vix"]
    profile["_high_vix_spike"] = high_vix
    if high_vix:
        profile["step_trail_levels"] = base["step_trail_levels"] + r["extended_steps"]
    if name == "normal":
        profile["step_trail_levels"] = base["step_trail_levels"] + r["extended_steps"]
        if strong_trend(r, m):
            profile["target_fraction"] = r["expanded_target_fraction"]
    overlay = r["expiry_overlay"]
    clock = now.strftime("%H:%M")
    if overlay["enabled"] and expiry == now.date().isoformat():
        if clock >= overlay["start_clock"]:
            profile["target_delta"] = overlay["target_delta"]
            profile["delta_max"] = max(profile["delta_max"], overlay["target_delta"])
        profile["max_hold_minutes"] = min(profile["max_hold_minutes"], overlay["max_hold_minutes"])
        profile["entry_end_clock"] = min(profile["entry_end_clock"], overlay["entry_end_clock"])
        if clock >= overlay["tighten_clock"]:
            profile["step_trail_levels"] = profile["step_trail_levels"] + overlay["step_trail_levels"]
    if setup == "FAST_TICK_BREAKOUT":
        for field in ("stop_fraction", "breakeven_activation_fraction"):
            if high_vix and field == "stop_fraction":
                continue
            profile[field] = min(profile[field], r["tick"][field])
    return profile


def check_config(c, validate_flat):
    r = c.get("adaptive_routing")
    if not r:
        return

    def positive(section, keys, integer=False):
        for key in keys.split():
            v = section[key]
            if (
                isinstance(v, bool)
                or not isfinite(float(v))
                or v <= 0
                or (integer and not isinstance(v, int))
            ):
                raise Blocked("Invalid adaptive setting " + key)

    def fraction(section, keys):
        positive(section, keys)
        if any(section[k] >= 1 for k in keys.split()):
            raise Blocked("Adaptive fraction must be below one: " + keys)

    def clock(section, key):
        if datetime.strptime(section[key], "%H:%M").strftime("%H:%M") != section[key]:
            raise Blocked("Invalid clock " + key)

    try:
        if not (c.get("low_vix_regime") or {}).get("enabled"):
            raise Blocked("Adaptive routing requires its low-VIX profile")
        positive(
            r,
            "atr_recent_bars atr_baseline_bars cross_ema_period cross_lookback_bars chop_min_crosses chop_cooldown_minutes",
            True,
        )
        positive(r, "spike_atr_ratio strong_separation")
        fraction(r, "strong_efficiency chop_below_efficiency expanded_target_fraction")
        fraction(r["tick"], "stop_fraction breakeven_activation_fraction")
        fraction(c, "max_tick_chase_fraction max_tick_spot_chase_fraction")
        if (
            not r["ultra_low"]["vix_min"]
            < c["low_vix_regime"]["vix_min"]
            < r.get("normal_min_vix", c["vix_min"])
            < r["spike_above_vix"]
        ):
            raise Blocked("Invalid VIX regime boundaries")
        if (
            "normal_min_vix" in r
            and not c["low_vix_regime"]["vix_min"] <= c["vix_min"] <= r["normal_min_vix"]
        ):
            raise Blocked("Entry floor must lie between the low and normal VIX boundaries")
        if "spike_unconfirmed_max_lots" in r:
            positive(r, "spike_unconfirmed_max_lots", True)
            if r["spike_unconfirmed_max_lots"] > r["spike"]["max_lots"]:
                raise Blocked("Unconfirmed spike cap exceeds the spike lot limit")
        if r["max_entry_vix"] is not None and finite(r["max_entry_vix"]) <= r["spike_above_vix"]:
            raise Blocked("Invalid upper VIX bound")
        if r["chop"]["trend_efficiency_min"] >= r["chop_below_efficiency"]:
            raise Blocked("Chop entry threshold must be inside the chop band")
        for name in ("ultra_low", "chop", "spike"):
            check_override(r[name], PROFILE_KEYS, c)
            validate_flat({**c, **r[name]})
        check_override(r["tick"], TICK_KEYS, c)
        x = r["expiry_overlay"]
        check_override(x, EXPIRY_KEYS, c)
        for key in ("start_clock", "tighten_clock", "entry_end_clock"):
            clock(x, key)
        if not x["start_clock"] <= x["tighten_clock"] < x["entry_end_clock"] <= c["force_exit_clock"]:
            raise Blocked("Invalid expiry overlay clocks")
        fraction(x, "target_delta")
        positive(x, "max_hold_minutes")
        for levels in (r["extended_steps"], x["step_trail_levels"]):
            validate_flat({**c, "step_trail_levels": levels})
        floor = c["profit_floor"]
        positive(floor, "activation_inr")
        positive(floor, "max_lots", True)
        fraction(floor, "retain_fraction tight_trail_fraction conviction_efficiency")
        execution, stream = c["execution"], c["streaming"]
        for section, keys in (
            (execution, ("live_enabled", "auto_slice", "native_risk_exit")),
            (stream, ("enabled",)),
            (x, ("enabled",)),
            (floor, ("enabled",)),
        ):
            if any(type(section[k]) is not bool for k in keys):
                raise Blocked("Invalid mode switch")
        if execution["validity"] not in ("IOC", "DAY"):
            raise Blocked("Invalid order validity")
        positive(execution, "freeze_quantity max_lots_per_slice", True)
        positive(
            execution, "http_timeout_seconds status_poll_seconds status_timeout_seconds reconcile_seconds"
        )
        fraction(execution, "limit_buffer_fraction")
        positive(
            stream,
            "max_age_seconds reconnect_seconds auth_timeout_seconds ping_interval_seconds ping_timeout_seconds",
        )
        if stream["ping_interval_seconds"] <= stream["ping_timeout_seconds"]:
            raise Blocked("Ping interval must exceed ping timeout")
        positive(stream, "reconnect_attempts", True)
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise Blocked("Invalid adaptive configuration: " + str(exc)) from exc
