# HANDOFF — Nasdaq-100 (`US100Cash`) M15 Auto-Trading Bot

<!-- HANDOFF-SNAPSHOT machine-checked by tools/handoff_check.py; refresh with --update -->
| key | value |
|---|---|
| as_of_utc | 2026-12-09 18:00 |
| data_collection | 7199 |
| closed_trades | 22 |
| wins_losses | 8W/14L |
| win_rate_pct | 36.4 |
| engine_ledger_usd | 194.27 |
| true_equity_usd | 194.27 |
| live_era_trades | 22 |
| live_era_net_usd | -12.33 |
| log_covered_trades | 22 |
| log_bars | 2669 |
| log_last_bar_utc | 2026-12-09 18:00 |
| skip_rows | 5 |
| open_trade | none |
| spread_usd_per_trade | 0.30 |
<!-- /HANDOFF-SNAPSHOT -->

---

## 1. Executive State (Read First)

This repository auto-trades XM's **Nasdaq-100 Cash Index CFD (`US100Cash`)** on **15-minute (`M15`)** candles under **`/opt/nasdaq`** (cutover date **2026-10-24**; all legacy data discarded).

> **⚠️ Current review — 2026-12-09 (checked-in snapshot only; not VPS telemetry).** The snapshot is current through the engine watermark at **18:00 UTC** (2,669 forward M15 rows; 22 closed trades, 8W/14L; gross P/L **-$5.73**; equity **$194.27**; five skip rows; no open trade). The newest checked-in XM candle close is **18:15 UTC**. `handoff_check.py` passes after the HANDOFF refresh and reports zero local engine-lag bars, but that only compares files in this checkout. `status.json`'s `feed: OK` is timestamped at 18:00:03; it is not proof of current VPS health. In this sandbox, `feed_doctor.py --data-dir "$PWD"` reports the feed/heartbeat/warm-up files missing even though the checked-in quote witness is recent. `live_readiness.py --spread 0.30` is **NOT READY (0/6 gates; 22/100 trades; net -$12.33; 45.0% day-block probability; worst recent gap 660 min)**. Keep `FORWARD_TEST`, do not backfill missing bars, and keep the real-account executor locked off; actual VPS checks and the XM demo soak remain outstanding.

- **2026-11-18 update — the Readiness tab was blank because of a torn write, not a code path.** `forward_test_log.csv` carried **140 NUL bytes before the 2026-11-04 19:30 bar** (a partial/sparse append), so every strict reader failed closed and `/readiness` rendered *"Readiness could not be computed. Evidence unavailable or invalid: forward_test_log.csv contains unparseable rows…"* while `check_data.py` only warned "1 rows with unparsable timestamp/OHLC (skipped)" and exited 0. Fixed on this branch: `tools/repair_log.py` (`--check`/`--apply`, backup + strict re-validation, refuses lost-data holes), NUL/line diagnostics in `live_readiness.py` + `check_data.py` (a malformed row is now a FAIL, not a warning), and an engine append guard that never glues a row onto a torn tail. The checked-in log was repaired with the tool (only the 140 NULs removed; 1276 bars, values untouched) and the tab renders again: **6 closed trades (2W/4L), 0/6 data gates, worst open-market gap 690 min**. At that 2026-11-18 review the pipeline was still frozen: newest evidence was **2026-11-17 09:30 UTC** and `status.json` again shows the sidecar's `NO_RATES` / `(-10004, 'No IPC connection')` signature — task 1.0 on the VPS still applies (`tools/feed_doctor.py`, `systemctl status mt5feed-nasdaq nasdaq-engine`, and confirm the autosync cron is actually running).
- **2026-11-18 13:48 UTC update — pipeline restored, duplicate `Trade_Num` hardened, autosync heartbeat live.** Re-enabling the root autosync cron restored unattended sync/deploy (`data collection 5249`, `engine lag 0 bars`, `check_data` 0 fail / 2 historical gap warnings, **8 closed trades 3W/5L, equity $206.27, 1,384 bars, `/readiness` rendering 0/6 data gates and 8/100 trades**). A duplicate `Trade_Num` #7 caused by the `2026-11-17 09:41 UTC` mid-trade restart was renumbered once on the VPS (`21:15` row → `#8`, values and balance chain untouched) and prevented in code: single `_allocate_trade_num()` allocator, post-restore/post-close `next_trade_num` advance, fail-closed duplicate refusal in `log_trade()`, and `check_data.py` `FAIL` on duplicate/missing `Trade_Num` (see §9). `tools/autosync.sh` now writes a gitignored `autosync_heartbeat.json` surfaced read-only on `/readiness` (`STALE > 45 min`), and `tools/feed_doctor.py` reports elevated reconnect churn (`> 1.00/h`) as a standalone advisory when bars are fresh rather than mislabelling a flowing feed `STALE`.
- **2026-12-09 checkout verification:** `repair_log.py --check` is CLEAN; `check_data.py` has 0 failures and 3 warnings (35 gaps >45 min, 273 missing open-market M15 slots across 42 runs, and 3 trades spanning unscheduled gaps); 103 regression tests and smoke scenarios A–S pass with Flask installed; `live_path_probe.py` is 11/11 against fake MT5. The quote snapshot has 22 quote-matched round trips at $0.29 median / $0.30 mean (measured-cost net -$12.37); M15 parity reports 2,668/2,669 in-range log bars matched, with 2026-11-07 02:45 UTC the one unmatched forward bar. Of the 273 missing forward-log slots, 242 exist in the XM candle snapshot and 31 are absent from both local logs. These results are from checked-in/temp data, not current VPS services or a broker demo.
- **2026-12-01 checkout verification:** `repair_log.py --check` is CLEAN; `check_data.py` has 0 failures and 3 warnings (29 open-market gaps >45 min, 202 missing M15 slots across 34 runs, and 2 trades spanning unscheduled gaps); 103 regression tests and smoke scenarios A–S pass with Flask installed; `live_path_probe.py` is 11/11 against fake MT5. The quote snapshot has 100% M15 parity and measured round-trip cost of $0.29 median / $0.31 mean for 16 quote-matched trades. These results are from checked-in/temp data, not current VPS services or a broker demo.
- **Day-0 Nasdaq ledger:** Root `trades.csv`, `forward_test_log.csv`, `skipped_trades.csv`, and `status.json` start clean at **$200.00** equity (`0W/0L`, `symbol: "US100Cash"`, `timeframe: "M15"`).
- **Execution mode:** `TRADING_MODE = "FORWARD_TEST"` and `DATA_SOURCE = "MT5"` by default. Both the direct `MetaTrader5` path and the Linux Wine atomic file-bridge (`tools/mt5_executor.py` via `/opt/nasdaq/mt5_bridge/`) are implemented. `tools/live_path_probe.py` reports `11/11` checks against **fake MT5 in temporary directories**, not a broker demo. `MT5_EXEC_ENABLED=0` and `MT5_EXEC_ALLOW_REAL=0` remain locked off until the preceding phases and demo validation (`docs/START-LEVER1.md`) complete.

---

## 2. Instrument & Strategy Specification (`US100Cash` M15)

| Parameter | Value | Meaning on `US100Cash` (~20,500) |
|---|---|---|
| `SYMBOL_MT5` / `DATA_SOURCE` | `"US100Cash"` / `"MT5"` | XM Nasdaq-100 Cash Index CFD via local Wine MT5 terminal |
| `CANDLE_SECONDS` | `900` (`M15`) | 15-minute bars (4 bars/hour); closed-bar evaluation |
| `CONTRACT_SIZE` / `LOT_SIZE` | `1.0` / `0.10` | `$0.10` per index point at XM's `0.10` min lot (`100` pts = `$10.00`) |
| `ASSUMED_SPREAD_USD` | `0.25` | `2.5` index points x `$0.10/pt` round-trip cost assumption |
| `MAX_SPREAD_POINTS` / `MAX_SPREAD_TO_1R` | `8.0` pts / `0.35` | Hard live spread guard (`$0.80` at `0.10` lot or `35%` of 1R) |
| `LOOKBACK_PERIOD` | `20` | 20 x M15 = **5 hours** structural floor/ceiling |
| `FLOOR_BUFFER_PCT` | `0.0012` | `0.12%` (~24.6 pts at 20,500) touch tolerance |
| `WICK_RATIO_TARGET` | `0.15` | Rejection wick >= `15%` of candle range |
| `EMA_FAST` / `EMA_SLOW` | `50` / `200` | `12.5h` / `50h` (~2.2 trading days); seeded immediately via `mt5_warmup_candles.json` |
| `EMA_SLOPE_LOOKBACK` | `12` | `EMA50` rising/falling vs **3 hours** (12 M15 bars) ago |
| `MAX_BELOW_EMA_ATR` | `0.50` | Adverse entry distance cap from `EMA50` (`0.50 * ATR`) |
| `RSI_MIN` / `RSI_MAX` | `40.0` / `70.0` | BUY `(40, 70)`, mirrored SELL `(30, 60)` |
| `ATR_SL_MULT` / `ATR_TP_MULT` | `2.0` / `4.0` | `1:2` R:R (`33.3%` breakeven decisive WR) |
| `MIN_ATR_PERCENT` / `MAX_ATR_PERCENT` | `0.0004` / `0.0080` | `0.04%–0.80%` (`~8–164` pts on M15 at `20,500`) |
| `SL_COOLDOWN_*` | `30m` / `60m` | 2 M15 bars after 1 SL; 4 M15 bars after 2+ consecutive SLs |
| `MAX_DAILY_LOSSES` / `MAX_DAILY_LOSS_USD` | `3` SLs / `$15.00` | Daily UTC circuit breaker |

---

## 3. Market Hours & Session Blackouts (`America/New_York`)

`US100Cash` follows the CME Globex Nasdaq-100 session. All schedule checks in `trade_filter.py` convert UTC to `America/New_York` (`zoneinfo.ZoneInfo`) so US DST shifts never misalign the cash open or rollover break:

1. **Market Quiet / Closed (`is_market_quiet`):**
   - **Weekend:** Friday `16:55 ET` through Sunday `18:10 ET`
   - **Daily CME maintenance break (Mon–Thu):** `16:55 ET` through `18:10 ET`
   - Suppresses false stale-feed alerts in `engine.py`, `tools/mt5_quotes.py`, `tools/xm_quote_report.py`, and `tools/check_data.py`.
2. **Entry Blackouts (`BLACKOUT_WINDOWS_ET`):**
   - `08:25–08:40 ET` — US `08:30 ET` high-impact macro releases (CPI / NFP / PPI / Retail Sales)
   - `09:25–09:45 ET` — NASDAQ `09:30 ET` cash open whip-saw
   - `16:45–18:15 ET` — CME daily close & rollover spread spike

---

## 4. Server Layout (`/opt/nasdaq`) & Services

| Systemd Unit | Source Template | Runtime | Role |
|---|---|---|---|
| `nasdaq-engine` | `deploy/nasdaq-engine.service` | `/opt/nasdaq/venv/bin/python` | Runs `engine.py` |
| `nasdaq-dashboard` | `deploy/nasdaq-dashboard.service` | `/opt/nasdaq/venv/bin/python` | Runs `dashboard.py` on `0.0.0.0:6001` |
| `mt5feed-nasdaq` | `deploy/mt5feed.service` | Wine Python (`/root/.mt5`) | Runs `tools/mt5_feed.py` (`mt5_last_candle.json` + 250-bar `mt5_warmup_candles.json` + `mt5_feed_health.json` heartbeat) |
| `mt5quotes-nasdaq` | `deploy/mt5quotes.service` | Wine Python (`/root/.mt5`) | Runs read-only `tools/mt5_quotes.py` (`xm_data/` + 12,000-bar `candles_m15.csv` backfill) |
| `mt5exec-nasdaq` | `deploy/mt5exec.service` | Wine Python (`/root/.mt5`) | Runs `tools/mt5_executor.py` (`MT5_EXEC_ENABLED=0` dormant until armed) |

---

## 5. Immediate Next Operational Milestones

Follow `docs/EXECUTION-PLAN.md` in order; do not move to demo execution or real money while Phase 1 is blocked.

1. **Verify the pipeline on the actual VPS (P0):** this checkout now contains forward evidence through **2026-12-09 18:00 UTC** and XM candles through **18:15 UTC**, but those files are snapshots, not live service telemetry. The sandbox's `feed_doctor.py --data-dir "$PWD"` finds no MT5 feed/heartbeat/warm-up files; that is not a verdict on the VPS. On `/opt/nasdaq`, run task 1.0 of `docs/EXECUTION-PLAN.md` and the §6 ladder: check `feed_doctor.py`, `systemctl status mt5feed-nasdaq nasdaq-engine`, recent journals, autosync cron/heartbeat, fresh M15 progression, and `handoff_check.py`. Restart only when the live doctor/runbook identifies a stopped or dead sidecar. Compare the 273 missing open-market slots, the recent 660/330-minute runs, the 31 slots absent from both local logs, and the unmatched 2026-11-07 02:45 forward bar with XM history and VPS journals. Never rewrite or backfill the forward log to make a gate pass.
2. **Keep accumulating forward-test evidence:** the checked-in sample is **22/100 post-gate trades, 0/6 data gates**, with **-$12.33** net using the current quote-sample mean cost of $0.30 (or **-$12.37** using each trade's measured entry/exit cost). After Phase 1's live verification and gap investigation, keep `mt5feed-nasdaq` and `nasdaq-engine` healthy and accumulate genuine forward-test trades. Use the XM historical backtest for context, not as a substitute; avoid changing strategy parameters based on this small sample.
3. **Later, perform the demo soak:** only after the preceding phases, follow `docs/START-LEVER1.md` on an XM **demo** account, keep `MT5_EXEC_ALLOW_REAL=0`, and verify 5–10 actual demo round-trips plus position reconciliation and HALT flatten. The offline fake-MT5 probe is not that soak.

---

## 6. Standard Diagnostic & Replay Commands

```bash
# Always run integrity + freshness + regression checks first:
python3 tools/feed_doctor.py          # feed reason/heartbeat/witness (exit 0 OK, 1 stale, 2 broken)
python3 tools/repair_log.py --check   # torn/NUL-padded evidence rows (exit 1 -> --apply, backup first)
python3 tools/check_data.py
python3 tools/handoff_check.py
python3 tools/smoke_test.py
python3 tools/live_path_probe.py

# XM US100Cash spread, contract-spec, and M15 candle parity report:
python3 tools/xm_quote_report.py

# Historical / forward-book statistical & replay reports (at the current measured $0.30/trade cost):
python3 tools/backtest.py xm_data/candles_m15.csv --spread 0.30
python3 tools/live_readiness.py --spread 0.30
python3 tools/win_rate_report.py --spread 0.30
python3 tools/pathwalk_sims.py --spread 0.30 --census
python3 tools/analyze_losers.py --spread 0.30
python3 tools/phantom_trades.py --spread 0.30
python3 tools/pressure_report.py
```

---

## 7. Go-Live Readiness Gates (`US100Cash`)

Before switching `MT5_EXEC_ALLOW_REAL=1` on a real-money XM account (`docs/START-LEVER1.md`):
1. **Contract & Cost Verification (`tools/xm_quote_report.py`):** `calc_profit_usd_0.10lot_plus_100pts == 10.0`, `volume_min <= 0.10`, median live spread `<= 3.5` pts (`$0.35` at `0.10` lot), and M15 candle parity `OK`.
2. **Statistical Edge (`tools/backtest.py` + `tools/live_readiness.py`):** Day-block bootstrap `P(net/trade > 0) >= 90%` and break-even/assumed spread cover `>= 2.0x` at measured XM spread.
3. **Execution Soak (`tools/live_path_probe.py` + XM Demo):** Zero orphaned positions, zero duplicate orders, verified SL/TP deal reconciliation by `position_id`, and verified `/opt/nasdaq/HALT` emergency flatten.

---

## 8. Key Reference Docs

- `docs/NASDAQ-OPS.md` — `/opt/nasdaq` install, systemd service map, Wine `tzdata` setup & triage runbook
- `docs/STALE-FEED-TRIAGE.md` — STALE_FEED/FEED_* reason taxonomy, sidecar heartbeat, shared-VPS/shared-login checklist
- `docs/START-LEVER1.md` — Wine `mt5_executor.py` Stage A/B/C live execution protocol
- `docs/XM-LOGGER.md` — Read-only `mt5_quotes.py` & `xm_quote_report.py` reference
- `docs/AUTOSYNC.md` — Unattended 15-min data sync & smoke-gated auto-deploy
- `docs/ACCELERATE-TESTING.md` — Fast 6-month XM M15 historical backtest workflow

---

## 9. Data Conventions

- **`trades.csv` `Trade_Num` invariant:** `Trade_Num` is a positive integer (`>= 1`) that is **unique, strictly increasing, contiguous (`#1..#N`), and never reused across restarts**. Every entry path in `engine.py` (simulated, direct MT5, direct MT5 `None`-reconcile, Wine bridge, legacy status restore without a number, and startup broker reconciliation) allocates via `_allocate_trade_num()`, returning `max(next_trade_num, max_closed_in_trades_csv + 1)` and immediately advancing `next_trade_num`. Both `restore_open_trade_from_status()` and every close/`log_trade()` force `next_trade_num >= max(next_trade_num, current_trade_num + 1, max_closed + 1)`. `log_trade()` fails closed if a row's `Trade_Num` already exists, is `<= max_closed`, is invalid, or if `trades.csv` cannot be verified cleanly — journaling `TRADE_NUM_DUPLICATE` / `TRADE_NUM_ORDER_ERROR` / `TRADE_NUM_ERROR` and skipping the append without ever rewriting history. `tools/check_data.py` exits `1` (`FAIL`, naming the numbers/lines) on duplicate, missing, blank, non-positive, or out-of-order `Trade_Num` values.
- **`trades.csv` `Profit` is GROSS** (`(exit - entry) * LOT_SIZE * CONTRACT_SIZE` in `FORWARD_TEST`; net broker deal P/L including swap/commission in `LIVE`). Spread haircuts are applied at report time via `--spread` and in `dashboard.py`. The tool/dashboard default remains `$0.25`; this HANDOFF snapshot uses the current measured mean of `$0.30` per round trip.
- **`forward_test_log.csv` timestamps** mark the **bar close in UTC** (`YYYY-MM-DD HH:MM:SS`, `:00/:15/:30/:45`), and logged indicators (`EMA_50`, `EMA_200`, `RSI`, `ATR`, `Dynamic_Floor`) are **PRE-update** for that candle.
- **`autosync_heartbeat.json` (gitignored runtime stamp):** atomically written by `tools/autosync.sh` (`HEARTBEAT_FILE`, default `/opt/nasdaq/autosync_heartbeat.json`) at the end of every locked run (`ts_utc`, `ts_epoch`, `status`, `exit_code`, `phase`, `push`, `deploy`, `feed`, `check`, `notify`) and read strictly read-only by `dashboard.py` on `/readiness` (`STALE` when older than 45 min).

---

## 10. Session & Push Protocol

1. Run `python3 tools/check_data.py` and `python3 tools/handoff_check.py` before interpreting any numbers.
2. Never edit live code directly on the server — `tools/autosync.sh` skips deploys if `/opt/nasdaq` is dirty.
3. Run `python3 tools/smoke_test.py` and `python3 tools/live_path_probe.py` before every commit.
4. Refresh the snapshot block with `python3 tools/handoff_check.py --update` whenever ledger/config facts change, then commit and push to the active branch.
