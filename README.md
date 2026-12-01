# 🏆 Winner of 51: `A19 [g]` (`Chennai_WideRunner_32 [g]`)

The **Undefeated Champion Bot (`A19 [g]` / `Chennai_WideRunner_32 [g]`)** from the 51-bot Master Cross-Tournament (`50-0-0`, `150 / 150` points across all `1,275` pairwise head-to-head matchups).

The ₹50,000 configuration runs the four tournament setups with adaptive exits and sizing. Practice is the default. Production order submission requires explicit live mode.

## Run the bot

Use Python 3.10+ and set `UPSTOX_ACCESS_TOKEN`, or enter it at the terminal prompt. Replay and REST practice use the standard library. Install the pinned SDK for market and portfolio WebSockets.

```bash
python3 -m pip install -r requirements.txt
python3 winner_51_bot.py status
python3 winner_51_bot.py run --folder adaptive_practice_session
python3 -m unittest discover -v
```

The existing `run_live.py`, `Run_Bot.sh` and `Run_Bot.bat` launch practice. Start the upgraded practice configuration in a fresh folder if the old wallet fingerprint differs. Live and practice each require their own persistent directory. The bot refreshes the 50 constituents into the session directory. Use `--constituents-csv PATH` to supply the official daily CSV when the download is unavailable.

### Live execution

Use an order-enabled token and the static IP registered with Upstox. Set `execution.algo_name` when the app has an exchange-approved strategy. Reuse the same live directory and account on restart. [Upstox order API](https://upstox.com/developer/api-documentation/v3/place-order/) · [Static IP and algo app setup](https://upstox.com/developer/api-documentation/announcements/algo-trading-circular/)

```bash
python3 winner_51_bot.py run --mode live --confirm-live --folder live_order_session
```

Startup authenticates the daily token, verifies the NFO, intraday and LIMIT entitlements, reads both registered IPs, compares them with the host’s public egress from an unauthenticated ipify lookup, and checks HTTPS reachability of the V3 placement route with OPTIONS. Upstox authorizes each actual order on submission. Unowned NIFTY exposure, an unverifiable route, or a static-IP rejection halts entries. The exact inventory and critical alerts appear in the terminal and `live_alerts.jsonl`. [Upstox profile](https://upstox.com/developer/api-documentation/get-profile/) · [Registered static IPs](https://upstox.com/developer/api-documentation/get-app-static-ips/)

Each child is a locally sized V3 order with `slice=false`. Its quantity is a whole number of lots bounded by the contract freeze, 1,755 units and 27 lots. Order mutations share one account quota on the execution host. Each dispatch is journaled before it leaves the process. Acknowledgements, child rejections and verified fills are reconciled by order ID or tag against the broker position. A residual buy needs a fresh signal. Retain the live directory for wallet, charge and order recovery. [Contract metadata](https://upstox.com/developer/api-documentation/get-option-contracts/) · [Shared order limits](https://upstox.com/developer/api-documentation/rate-limiting/)

Practice and Live cap the full premium plus round-trip fees at the cash available above buffered capital, subject to the profile’s premium allocation limit. Separately, the modeled stop loss is the premium multiplied by the greater of 1.5 times the active stop fraction and 22%, plus round-trip fees. It must fit the configured trade budget, the remaining daily loss allowance and any active trailing daily floor. A larger price gap can exceed that modeled loss. Live rechecks both limits at the buy ceiling with fresh broker funds and fee quotes for every child. Fills use broker quantities and prices. Intraday fees use reported order charges when available, otherwise a reserve of at least ₹40 per child per side. The wallet applies a settled F&O day total once the archived exchange trade IDs, sides and quantities match the strategy’s entire day. On a mixed account the strategy keeps its fee reserve and separately records the broker’s account-wide charges. [Brokerage estimate](https://upstox.com/developer/api-documentation/get-brokerage/) · [Trade charges](https://upstox.com/developer/api-documentation/get-trade-charges/)

Normal exits use a marketable limit within a 2% spread. A hard account stop, trailing daily floor breach or 15:15 IST cutoff can use a V3 MARKET sell with `market_protection=-1` when the spread is wider. Creating `STOP` or pressing Ctrl+C also inhibits buys. Square-off cancels owned working orders, checks racing fills and sells confirmed net quantity. Flat confirmation requires terminal evidence and zero broker exposure. A stalled market snapshot leaves the risk loop active. Degraded portfolio streaming triggers REST reconciliation every risk cycle. [Market protection](https://upstox.com/developer/api-documentation/v3/place-order/) · [V3 market feed](https://upstox.com/developer/api-documentation/v3/get-market-data-feed/)

## Signals, regimes and account risk

The 1-minute votes, tick thrust, morning TWAP breakout and flag pattern use the existing setup thresholds. A primary proposal that fails its signal gates releases the morning and flag checks. Coverage, freshness, VIX and event vetoes apply throughout. The rolling 15–25 minute delta-breadth rescue still uses 56% directional agreement and a minimum of 45 valid names. The default entries are `1M_MOMENTUM`, `MORNING_TWAP_BRK` and `G_FLAG_BRK`. To enable `FAST_TICK_BREAKOUT`, set `fast_tick_enabled` to true. It requires VIX ≥14, completed five-minute trend efficiency ≥0.45, and fresh Upstox spot and tick-window samples stamped `source="ws"`. A switch to REST between proposal and confirmation cancels the pending tick entry. Each tick retains its own transport in mixed-feed snapshots. The breakout aborts above a 2% ask increase or 0.06% directional spot extension. Its breakeven trigger is capped at 5%. The 8% stop cap applies outside high-VIX spikes.

| Entry regime | ₹50,000 profile |
| --- | --- |
| Ultra-low, 9 ≤ VIX < 10.5 | Entries are blocked by default, including ATR spikes. Explicitly enabling `ultra_low_vix_enabled` restores the ITM scalp profile. |
| Low, 10.5 ≤ VIX < 14 | One lot, delta 0.65, stop 7.5%, target 14.5%, maximum hold 35 minutes. |
| Normal, 14 ≤ VIX ≤ 20.5 | Up to two lots, delta 0.60, base target 32%. Aligned trend with efficiency ≥0.45 and EMA separation ≥0.60 ATR expands the target to 68%. Additional peak/lock levels are 35/27%, 45/36%, and 60/49%. |
| Chop | Efficiency <0.25 and ≥4 minute-close crossings of VWAP or EMA within 20 bars. The primary trend-efficiency gate becomes 0.12. One lot, target 16%, breakeven at 4.8%, 30-minute cooldown after a stop. |
| Spike | At VIX >20.5, efficiency ≥0.45 and aligned 15–25 minute delta breadth allow two lots and a 68% target. The stop is 14% and the extended peak/lock ladder applies. The order must fit the ₹2,500 planned risk including modeled costs, buffered capital, daily risk and loss-streak limits. A spike from ATR alone, or missing directional confirmation, retains the one-lot cap and previous stop-risk comparison. |

The ₹50,000 configurations set the entry floor to 10.5 and the Normal boundary to 14.0. Above the entry floor, a volatility spike has priority across regimes. The ATR trigger compares the most recent three intraday five-minute true ranges with 1.8× the prior 14. Within low VIX, chop or spike inherits the low-VIX day and holding limits. Cross counts use the available current-session bars, up to 180 minutes. They use EMA alone when index bars have no volume. The entry profile stays with the position. Throughout the IST contract expiry date the hold cap is 25 minutes and the entry cutoff is 13:30. Target delta moves to 0.68 at 11:30, and the ladder tightens at 13:00.

The original peak-to-lock ladder and both 8- and 11-minute stall exits are preserved. The ₹50,000 account floor is ₹30,000 plus a ₹2,000 buffer. The day loss cap is ₹4,000 and scales downward on smaller equity. Realized profit of ₹1,500, scaled to day-start equity, activates a floor of 70% of peak marked daily profit. Further entries require aligned breadth, efficiency ≥0.35, one-lot sizing and enough profit above the floor to cover planned loss. The active position trails at 1.8%. Touching the floor halts entries for the day and requests liquidation. `daily_profit_lock` is used only when the trailing floor is disabled.

## Replay

```bash
python3 winner_51_bot.py replay --input /path/to/snapshots.jsonl.gz --folder /tmp/fast-replay
```

Default replay applies the same notional and stressed-stop limits as Practice and Live. To reproduce the frozen `6dad60e` strategy scorecard on the synthetic tape, use the benchmark flag.

```bash
python3 winner_51_bot.py replay --strategy-benchmark --input /path/to/synthetic_snapshots.jsonl.gz --folder /tmp/strategy-reference
```

Use a fresh folder for each replay. The engine uses the recording’s IST timestamp. An open position at the 15:15 cutoff exits as `FORCE_EXIT_CLOCK`. When the recording ends earlier, the engine evaluates the last frame normally, then closes residual quantity at its fresh executable bid as `REPLAY_SESSION_END` and clears pending entries. The same rule applies at a date change and at end of file. `--close-at-tape-end` is accepted for compatibility. The comparison reports recording-boundary exits separately.

```bash
python3 compare_replay.py --before /tmp/baseline-run --phase4 /tmp/dd050ce-run --after /tmp/refined-run \
  --tape /path/to/snapshots.jsonl.gz --out scorecard.json
```

## Archived results from the original configurations

| Session / Period | Wallet | Trades (`W/L`, `WR%`) | Profit Factor | Net P&L (`Ret%`) | Outcome |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Tournament Period (`Sep 1 – Oct 30, 2026`)** | ₹50,000 | `62` (`41W/21L`, `66.1%`) | **`2.85`** | **`+₹53,479.57 (+106.96%)`** | **Tournament Champion** 🏆 |
| **August 2026 (`21` Days Continuous)** | ₹100,000 | `21` (`10W/11L`, `47.6%`) | **`1.28`** | **`+₹3,423.21 (+3.42%)`** | Profitable |
| **Sep – Nov 2026 (`48` Days Continuous)** | ₹100,000 | `75` (`49W/26L`, `65.3%`) | **`2.48`** | **`+₹132,569.42 (+132.57%)`** | Multi-Month Winner |
| **March 2026 (`19` Days Continuous)** | ₹100,000 | `40` (`24W/16L`, `60.0%`) | **`1.30`** | **`+₹10,043.72 (+10.04%)`** | Profitable |
| **April 2026 (`20` Days Continuous)** | ₹100,000 | `44` (`28W/16L`, `63.6%`) | **`1.63`** | **`+₹19,790.40 (+19.79%)`** | Profitable |
| **Combined Mar – Apr 2026 (`39` Days)** | ₹100,000 | `79` (`47W/32L`, `59.5%`) | **`1.60`** | **`+₹46,315.00 (+46.31%)`** | Substantial Gain |
| **Nov 11, 2026 (Live Recorded Replay)** | ₹100,000 | `2` (`0W/2L`, `0.0%`) | `0.00` | **`-₹2,273.72 (-2.27%)`** | Strict Stop Discipline |
| **Nov 12, 2026 (Live Replay)** | ₹100,000 | `2` (`2W/0L`, `100.0%`) | `∞` | **`+₹2,684.00 (+2.68%)`** | Perfect Day |
| **Nov 13, 2026 (Live Practice Session)** | ₹50,000 | `2` (`1W/1L`, `50.0%`) | **`1.82`** | **`+₹1,386.93 (+2.77%)`** | **Beat 15 Iter Winner** 🏆 |
| **Nov 16, 2026 (Full-Day Practice)** | ₹50,000 | `0` (`0W/0L`) | `N/A` | **`₹0.00 (0.00% DD)`** | 100% Capital Preserved |
| **Nov 17, 2026 (Live Practice Session)** | ₹50,000 | `4` (`3W/1L`, `75.0%`) | **`2.15`** | **`+₹2,212.67 (+4.43%)`** | **Beat 15 Iter Winner** 🏆 |
| **Nov 18, 2026 (Live Practice Session)** | ₹50,000 | `3` (`1W/2L`, `33.3%`) | `0.15` | **`-₹3,281.27 (-6.56%)`** | Controlled Risk / 1-Lot Discipline |
| **Nov 20, 2026 (Live Practice Session)** | ₹50,000 | `3` (`3W/0L`, `100.0%`) | **`∞`** | **`+₹2,211.45 (+4.42%)`** | **Perfect Day / 100% Win Rate** 🏆 |

---

## 📁 Directory Structure & File Map

```
winner of 51/  (also symlinked as "winner 51")
├── winner_51_bot.py              # Main standalone executable CLI bot
├── run_live.py                   # One-click live practice trading script
├── Run_Bot.sh                    # Mac/Linux launcher script
├── Run_Bot.bat                   # Windows launcher script
├── test_bot.py                   # Unit test and self-test verification suite
├── fast_practice.py              # Champion execution engine & FastUpstox adapter
├── adaptive.py                   # Causal regime metrics and configuration
├── streaming.py                  # Upstox market and portfolio streams
├── live_broker.py                # Verified broker orders and account reconciliation
├── compare_replay.py             # Before/after scorecard and archive evidence
├── core.py                       # Standalone core trading primitives & math
├── market.py                     # Market data and breadth calculation helpers
├── strategies.py                 # Technical indicator calculations
├── engine.py                     # PaperEngine base class
├── nifty_membership.json         # NIFTY 50 constituents key mappings
├── config_50k.json               # ₹50,000 initial wallet configuration
├── config_100k.json              # ₹100,000 initial wallet configuration
├── config_fast_practice_50k.json # (Compatibility config alias)
├── config_fast_practice_100k.json# (Compatibility config alias)
└── results/                      # Complete organized trade logs & summaries
    ├── aug_2026/                 # August 2026 results (+₹3,423.21)
    ├── sep_nov_2026/             # Sep-Nov 2026 results (+₹132,569.42)
    ├── mar_apr_2026/             # March & April 2026 comparison (+₹46,315.00)
    ├── nov_11_2026/              # Nov 11 results
    ├── nov_12_2026/              # Nov 12 results (+₹2,684.00)
    ├── nov_13_2026_live/         # Nov 13 live practice (+₹1,386.93)
    ├── nov_16_2026_full_day/     # Nov 16 full-day replay (₹0.00 / 0% DD)
    ├── nov_17_2026_live/         # Nov 17 live practice (+₹2,212.67)
    ├── nov_18_2026_live/         # Nov 18 live practice (-₹3,281.27)
    └── nov_20_2026_live/         # Nov 20 live practice (+₹2,211.45, 100% WR)
```
