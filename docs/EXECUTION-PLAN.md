# Execution Plan — Nasdaq-100 (`US100Cash`) M15 Bot

**Branch:** the active development branch (`arena/...`); never work on `main` directly
**Reviewed:** 2026-10-30; re-reviewed 2026-11-02 12:35 UTC, 2026-11-13, 2026-11-17, 2026-11-18 (torn-write repair + 13:48 UTC post-recovery review), 2026-12-01, and **2026-12-09 (checkout-only readiness refresh)**
**Status:** **Offline verification is green in this checkout, but Phase 1 is not complete: actual VPS feed/engine verification and investigation of the log-gap warnings remain P0. Phase 2 is forward-test only: 22/100 post-gate trades, 0/6 data gates.** The checked-in engine watermark is **2026-12-09 18:00 UTC** (2,669 M15 rows; 22 closed trades, 8W/14L, equity $194.27) and the XM candle snapshot reaches **18:15 UTC**. `handoff_check.py` reports zero lag between these local files; `tools/feed_doctor.py` in this sandbox reports `FILE_MISSING` for the local feed/heartbeat/warm-up files. Neither result proves current VPS service health.

`check_data.py` exits 0 with **3 warnings** (35 gaps >45 min, 273 missing M15 slots across 42 runs, and 3 trades spanning unscheduled log gaps). `live_readiness.py --spread 0.30` reports **NOT READY, 0/6 gates** (22 trades; by-day bootstrap 45.0%; net -$12.33; worst recent open-market gap 660 min). The quote snapshot measures $0.29 median / $0.30 mean per round trip across 22 trades with fresh entry/exit quotes (net -$12.37 using each trade's measured cost), so $0.25 is optimistic; use measured all-in costs when available. Do not backfill missing forward-test bars, change strategy/gates based on this small sample, or enable real-money execution.

The 2026-10-30 outage and 53 permanently lost open-market M15 bars, reconnect and safe-autosync fixes, torn-write repair, and duplicate-trade-number fix are documented in the dated notes below. The sandbox is not the MT5 host: finish task 1.0 on the actual VPS using `docs/STALE-FEED-TRIAGE.md` §5, and follow the controlled autosync rollout in `docs/AUTOSYNC.md` before relying on the deploy script. A `feed: OK` in `status.json` is a timestamped snapshot, never proof of live health.

Every prompt in this session should follow this plan. Work is ordered: **stabilize → evidence → soak → gates → live**. Do not skip a phase.

---

## Phase 1 — Stabilize & Verify (this session)

Goal: make the repo self-describing and the dashboard show a trustworthy readiness picture.

| # | Task | Command / Artifact | Acceptance |
|---|------|-------------------|------------|
| 1.0 | **Verify the feed sidecar and engine on the actual VPS** (P0) | On `/opt/nasdaq`, run `python3 tools/feed_doctor.py` and `systemctl status mt5feed-nasdaq nasdaq-engine`; follow `docs/STALE-FEED-TRIAGE.md` §5. Restart only if the doctor/runbook identifies a stopped or dead sidecar; then verify fresh warm-up/feed files and engine logs. | `feed_doctor.py` → OK; `mt5_warmup_candles.json` refreshed; `status.json` `last_update` within one bar of now; `forward_test_log.csv` grows every 15 min; `python3 tools/handoff_check.py` reports no engine lag. Do **not** backfill missing forward-test bars, and treat the first ~14 post-outage bars as indicator-contaminated |
| 1.1 | Refresh HANDOFF snapshot | `python3 tools/handoff_check.py --update` | `docs/HANDOFF.md` snapshot block matches live data (no `[ drift ]` / `[ STALE ]`, no engine lag) |
| 1.2 | Run full verification ladder | `tools/feed_doctor.py`, `tools/check_data.py`, `tools/smoke_test.py`, `tools/live_path_probe.py` | 0 failures; all warnings investigated, including any CME maintenance-boundary gaps |
| 1.3 | Verify **Readiness** tab | `dashboard.py` — nav tab + `/readiness` panel | Tab renders the current feed verdict, the same six data gates as `live_readiness.py`, trade stats, readiness verdict and an unsigned non-data checklist |
| 1.4 | Commit + push | `git commit` / `git push origin <active branch>` | Working tree clean; work remains on the active development branch |

**Definition of done for Phase 1:** `python3 tools/check_data.py` exits 0 with its warnings investigated, `tools/handoff_check.py` reports no problems, the offline tests and execution probe pass, the dashboard loads on `:6001` with a working Readiness tab, and `tools/feed_doctor.py` is verified on the actual MT5 host.

### Phase 1 verification notes — checkout snapshot, 2026-10-30

- The HANDOFF snapshot has been refreshed. `check_data.py` exits 0 but reports **18 missing M15 slots**. Four are 21:00 UTC bars adjacent to the daily maintenance break; **14 occurred during open-market hours on October 30** (04:45–05:00, 06:00–07:00, 07:30–08:00 and 08:30–08:45 UTC). All missing slots are present in the checked-in XM candle backfill. Their absence from the engine's forward log is **not yet proven explained**; investigate the engine/feed/journals on the VPS. Do not edit or backfill the forward ledger to hide the gaps.
- **Autosync rollback race (leading hypothesis, not proven):** `tools/autosync.sh` committed live data, merged upstream, smoke-tested, and on failure ran `git reset --hard` to the pre-merge commit — erasing rows the still-running engine/XM logger wrote after the data commit. Data collection 4740 (04:45:01) contains candles only through 04:30; a failed deploy rolled back at 04:45:05 and another at 05:00, while the engine journal/EMAs show it processed candles now missing from the CSV. Timing fits, but precise write times are unverified and no trade loss has been established. **Fix status (2026-10-30, this branch):** rollback rewritten to preserve concurrent writes through merges/conflicts/aborts/smoke failures (data-only commits around every step, out-of-worktree backup + verification, no `reset --hard`, fail-safe no-push + non-zero exit if preservation is unverifiable), with deterministic temp-repo integration tests in `tests/test_autosync.py` (also run by smoke Scenario S). **Not deployed:** merging this to `main` would let the *currently deployed, unsafe* autosync perform the deploy (bash also reads its own script file incrementally, so a mid-run self-update is itself hazardous). Deploy only via the controlled procedure: operator pauses cron, updates `tools/autosync.sh` on the VPS by hand, verifies, resumes cron — awaiting operator approval.
- **`feed_doctor.py` XM witness time bug (fixed on this branch):** the witness treated `candles_m15.csv`'s `bar_close_utc` as an *open* time and added 15 minutes, so the reported bar age was one bar too fresh (a bar closed 21 min ago read as 6 min) and could wrongly prove MT5 alive. It now resolves the timestamp column from the header, reports open/close correctly, and fails closed on unknown schema. Regression: `tests/test_feed_doctor.py` + smoke Scenario R.
- `feed_doctor.py` returns `FILE_MISSING` in this isolated development checkout because there is no local MT5 feed/heartbeat. This does **not** establish the VPS feed's present state; rerun the doctor and verification ladder on `/opt/nasdaq`.
- The offline smoke suite and `live_path_probe.py` exercise temporary files and **fake MT5**, not a real XM demo or live account. Passing them does not complete the execution soak.
- The checked-in ledger has **1/100** post-gate trades. `live_readiness.py --spread 0.25` currently shows **0/6** data gates passing: the sample and the 90-minute open-market gap fail; four statistical gates remain unknown. The dashboard also checks current feed/heartbeat and snapshot freshness independently.

The Readiness page and CLI deliberately fail closed on missing/malformed evidence. Scheduled closures split gap runs, but missing open-market candles remain visible. `UNKNOWN` is not `PASS`; even 6/6 data gates passing does not replace the manual contract/cost, demo-soak and kill-switch sign-offs.

### Re-review notes — 2026-11-02 12:35 UTC (engine freeze)

Re-ran the ladder in this checkout. **The plan was stale in the specific way that matters: it described a working-but-quiet forward test, while the evidence pipeline has actually been dead since Friday.**

| Evidence | Value | Reading |
|---|---|---|
| `xm_data/quotes-2026-11-02.csv` last row | `2026-11-02 12:29:30 UTC`, 0 gaps > 90 s all day, spread 2.90 pts | XM logger + MT5 + Wine bridge are **alive right now** |
| `xm_data/candles_m15.csv` last bar | `2026-11-02 12:30 UTC` (12,514 rows) | Backfill current; the missing 2026-10-30 slots are all present here (21/21 checked) |
| `forward_test_log.csv` last row | `2026-10-30 20:45 UTC` (364 rows) | Engine stopped writing at Friday's 16:45 ET bar |
| `status.json` `last_update` | `2026-10-30 20:45:03` | No status write since then → no candle processed |
| Gap, open-market only | **53 M15 bars / 63.7 h wall clock** | ~2.7 days of forward-test evidence lost; `live_readiness.py` stuck at 1/100 trades |
| `feed_doctor.py` | `BROKEN - FILE_MISSING` | Expected in this checkout (no `/opt/nasdaq`); says nothing about the VPS |
| `check_data.py` | exits 0, 2 warnings (18 missing M15 slots + 90-min gaps) | Unchanged since 2026-10-30; it only inspects the log, so a frozen log passes |
| `live_readiness.py --spread 0.25` | 0/6 data gates; sample 1/100 FAIL, feed gap FAIL | Unchanged verdict |

**What this does *not* establish:** the cause. The checked-in files cannot distinguish (a) `nasdaq-engine` stopped/crash-looping, (b) engine running but unable to read `mt5_last_candle.json` (`mt5feed-nasdaq` dead or pointed at another path — quotes and the feed file come from *different* sidecars), or (c) an operator pause. Only `/opt/nasdaq` can answer that; run task 1.0 there.

**Second finding (fixed on this branch):** `handoff_check.py` could not see this outage. Every snapshot key is derived from the engine's own artifacts, and `as_of_utc` came from `status.json`, so a frozen engine produced a perfectly matching snapshot — `HANDOFF FRESH` for 2.7 days. It now compares the newest `xm_data/` candle with the engine watermark and reports **engine lag** in open-market M15 bars: STALE while the market is open (≥ `ENGINE_LAG_BARS` = 8), informational while the market is quiet (a Friday-close-frozen log is normal on Saturday). Regression: `tests/test_handoff_check.py`.

### Root cause — confirmed on the VPS, 2026-11-02 12:44 UTC

`systemctl status nasdaq-engine` shows `active (running) since 2026-10-26 17:41`, repeating
`MT5: feed stale [CANDLE_OLD] last closed M15 bar ...` every 60 s, and `journal.csv` holds
`STALE_FEED` alerts from 2026-11-02 10:10 onward. The engine is healthy and behaving
correctly. `feed_doctor.py` on `/opt/nasdaq` gives `STALE - CANDLE_OLD`, with:

- `mt5_last_candle.json` — exists, `mtime 2026-10-31 03:01:39`, candle frozen at
  `2026-10-30 20:45 UTC` → nothing published for ~2.7 days
- `mt5_feed_health.json` — `status: NO_RATES`, heartbeat 0 s (process alive),
  `offset 7200`, **`reconnects: 291`**, `last_error: copy_rates_from_pos failed:
  (-10004, 'No IPC connection')`
- witness — `xm_data/quotes-2026-11-02.csv` last quote 21 s old, `candles_m15.csv` last
  bar closed 14 min ago → MT5, Wine and the **quote logger** are all fine

**Diagnosis:** `mt5feed-nasdaq`'s MT5 handle died (the Wine terminal/session it attached to
restarted while the Python process kept running) and the sidecar could not recover, because
its bounded `shutdown()+initialize()` path only ran for `TICK_FROZEN` — never for
`NO_RATES`. So it kept rewriting a fresh heartbeat with a frozen feed file until someone
looked. `mt5quotes-nasdaq` is a separate process with its own handle, which is exactly why
the witness stayed healthy and why this looked like "engine stopped" from the repo.

**Fixed on this branch:** `tools/mt5_feed.py` now reconnects on `NO_RATES` /
`TERMINAL_DISCONNECTED` as well (`should_reconnect()`, still one attempt per
`MT5_FEED_RECONNECT_S`), and `tools/feed_doctor.py` now turns `NO_RATES` + `-10004` into an
explicit "restart mt5feed-nasdaq" step instead of printing `none - feed is healthy`
underneath a STALE verdict. Regression: `tests/test_mt5_feed_reconnect.py`,
`tests/test_feed_doctor.py`.

**Done at that 2026-11-02 review (operator, on the VPS):** `mt5feed-nasdaq` was restarted after the 12:44 UTC root-cause confirmation; the engine's first post-outage bar was 12:45 UTC and evidence then ran to 2026-11-04 08:15 UTC. **Still required every session (operator, on the VPS):** re-run `tools/feed_doctor.py` + the §6 ladder on `/opt/nasdaq` and confirm fresh bars/logs, current systemd state and autosync heartbeat. The checked-in snapshot now reaches 2026-12-01, but cannot prove VPS liveness; investigate the post-resume 90-minute gap (11-02 21:45→23:15) and other open-market gaps against server logs — `docs/STALE-FEED-TRIAGE.md` §5.

**Do not:** backfill `forward_test_log.csv` from `xm_data/` to "recover" the 53 bars (that would fabricate forward-test evidence and silently rewrite the record), or count the XM backfill toward the 100-trade gate. The 53 bars are permanently lost; the original 2026-11-02 review had 2 post-gate trades, and the current 2026-12-01 snapshot has 16.

### Re-review notes — 2026-11-17 (readiness re-verification; false-FRESH fixed)

Re-ran the ladder. It is green as a *code* baseline but the checkout has been frozen for
**13 days**, and the previous "Phase 1 verification green" claim was partly an artifact of a
gate that could not see a fully frozen pipeline.

| Evidence | Value | Reading |
|---|---|---|
| `handoff_check.py` (before) | `HANDOFF FRESH`, `age +0.0 h` | **False green.** Age was computed snapshot-vs-frozen-files, and engine-vs-feed lag was 0 because *both* sides stopped |
| `handoff_check.py` (after) | `HANDOFF STALE`, `wall age 312.2 h`, 819 open-market bars | Correctly fails closed |
| `check_data.py` | exit 0, 2 warnings | Only inspects file contents; a frozen log passes by design |
| `pytest tests/` | 74 passed | Baseline green (was 69; 5 new regressions added) |
| `smoke_test.py` | A–S all PASS | Offline only; not live evidence |
| `live_path_probe.py` | 11/11 | Fake MT5, not a broker demo |
| `live_readiness.py --spread 0.25` | exit 1, **0/6** data gates | Unchanged verdict: 2/100 trades, feed-gap FAIL |
| `feed_doctor.py` | `BROKEN - FILE_MISSING` | Expected in an isolated checkout, not evidence about the VPS |

**Fixed on this branch (tooling correctness — none of it creates trading evidence):**

1. **`handoff_check.py` `engine_lag()` had the same class of blind spot one level up.** The
   2026-11-02 fix compared the engine watermark with the newest XM candle, which catches
   "engine dead, logger alive". It could not catch "everything dead": when `mt5feed-nasdaq`
   *and* `mt5quotes-nasdaq` both stop, watermark and feed match exactly, `age` is `+0.0 h`,
   and the gate printed FRESH for 13 days. It now also compares the newest evidence (the later
   of engine watermark and XM data) with the **wall clock** and distinguishes
   `stale = "engine"` from `stale = "stale"` in the message. A checkout with no `xm_data/` is
   no longer "unknown" when the log itself is days old. Renamed the reporting field to
   `engine lag` and added a `newest evidence` line.
2. **`handoff_check.py --update` exited 0 while stamping a frozen snapshot.** It now prints the
   STALE reason and **exits 1** — the block is still rewritten (it should honestly reflect the
   files), but the run does not report success.
3. **`data_collection` was reported as `0` in any shallow clone** (it scraped `git log` with
   `-n 50`, and agent checkouts are shallow). `--update` then overwrote a real `5239` with `0`,
   destroying evidence. `_data_collection_number()` now widens the search and returns `None`
   when unknown, and `live_facts()` keeps the existing doc value in that case.
4. **`autosync.sh` silently downgraded a STALE handoff to a log line.** It now raises an
   `EXTRA` alert like `check_data.py` does, so a frozen pipeline pages instead of passing quietly.

**Still true and still the operator's job:** the VPS must be re-checked with task 1.0 and the
§6 ladder. Nothing above is evidence that the live pipeline is running; 814 of the 819 missing
open-market bars are *not* explainable by market closure and must be treated as lost
forward-test evidence — do not backfill.

### Re-review notes — 2026-11-18 (Readiness tab unusable: torn write in the evidence log)

The operator report was "it still says readiness cannot be computed". `/readiness` rendered
exactly that, with `Evidence unavailable or invalid: forward_test_log.csv contains unparseable
rows or changed while being read`. Phase 1 task 1.3 (Readiness tab) was therefore failing in
practice even though the code, the gates and the CLI were correct.

**Root cause (data, not code):** `forward_test_log.csv` carried **140 NUL bytes before the
2026-11-04 19:30:00 bar** (file size was exactly 180002 bytes - a partial/sparse append left a
hole, so that row did not start at column 0). `live_readiness.load_readiness_data()` compares
the count of rows `csv.DictReader` can parse with the count of rows in the file, correctly sees
a mismatch, and fails closed. Three things made that hard to see:

| Evidence | Before | Reading |
|---|---|---|
| `/readiness` | `NOT READY — EVIDENCE UNAVAILABLE`, "contains unparseable rows" | Correct fail-closed, zero diagnostic value |
| `tools/check_data.py` | exit **0**, `[WARN] 1 rows with unparsable timestamp/OHLC (skipped)` | Integrity gate passed a corrupted evidence file |
| `tools/live_readiness.py` | exit 1, same opaque message | CLI and tab agree, neither names the line |
| `git status` / data review | clean | The corruption is *inside* a committed row, not a stray line |

**Fixed on this branch (tooling correctness + one data repair; no trading evidence created):**

1. **`tools/repair_log.py` (new).** `--check` names the file, line, column and NUL count and
   exits 1; `--apply` removes **only** NUL bytes (plus a missing trailing newline), writes a
   `<file>.bak-YYYYmmddTHHMMSSZ` backup, re-validates the repaired pair with the strict
   `live_readiness` loader, and restores the backups / exits 2 if anything does not validate.
   It refuses when the padding hid *lost* row bytes: that is a human decision, not a repair.
   Nothing else is touched - no value, no row order, no row count, no backfill.
2. **`live_readiness.py`** detects NUL padding before parsing and raises with
   `forward_test_log.csv has 140 NUL byte(s) starting at line 530, column 0 - a torn or partial
   write ... run python3 tools/repair_log.py --check, then --apply`, plus line numbers for
   invalid/unordered bars. The gate logic is unchanged.
3. **`check_data.py`** fails (exit 1) on NUL bytes and on unparsable rows instead of warning and
   skipping them, so the autosync integrity gate can no longer bless a torn evidence file.
4. **`engine.py`** checks the log tail before appending (`ensure_appendable_log`): it never glues
   a bar onto a partial line, adds a missing newline, and warns with the repair command when the
   tail is NUL-padded. It never edits or truncates evidence.
5. **`forward_test_log.csv`** repaired with the tool: 140 NUL bytes removed, everything else
   byte-identical (1276 bars, same timestamps/OHLC, `check_data.py` exit 0).
6. **Regressions:** `tests/test_repair_log.py` (7 tests: check never writes, apply removes only
   padding, backups, lost-data hole refused, failed validation rolled back, trailing newline,
   engine guard) and a dashboard test asserting `/readiness` names the repair command.

**Result:** the Readiness tab renders again on the checked-in evidence - 6 closed trades (2W/4L),
**0/6 data gates** (sample 6/100, feed gate worst open-market gap 690 min), verdict
`NOT READY — FEED` in this isolated checkout, plus the unsigned non-data checklist.

**Still the operator's job (nothing above changes the verdict):**

- **Run the repair on the VPS if the file is still torn there:**
  `cd /opt/nasdaq && python3 tools/repair_log.py --check` (exit 1 → `--apply`). Do this after the
  deploy lands: autosync merges *data files* with "server wins", so a locally modified
  `forward_test_log.csv` keeps the server copy and the padding survives the merge.
- **Task 1.0 remains P0.** The pipeline is still frozen: newest evidence **2026-11-17 09:30 UTC**,
  `handoff_check.py` STALE (27.7 h), and `status.json` shows the sidecar signature from the
  October incident (`status: NO_RATES`, `last_error: (-10004, 'No IPC connection')`). Confirm the
  autosync cron is running at all - the feed self-heal is in `autosync.sh`, so a frozen pipeline
  with a dead handle means cron did not run or the whole host is down.
- **Do not** treat the repair as evidence: the 140-byte repair restores readability, not trades.

### Re-review notes — 2026-11-18 13:48 UTC (pipeline restored; duplicate `Trade_Num` fix, autosync heartbeat, feed churn advisory)

Live VPS state verified at **2026-11-18 13:48 UTC**: the 11-17→18 silence came from a
commented-out autosync cron line combined with `NOTIFY=off`. Cron is re-enabled and deploying
(`push: ok`, `deploy=[none]`, `data collection 5249`, `HEAD == origin/main`, `handoff: fresh`,
`engine lag 0 bars`, `check_data 0 fail / 2 warn` on historical gaps only). The ledger holds
**8 closed trades (3W/5L, equity $206.27, 1,384 logged M15 bars)** and `/readiness` renders
cleanly (**0/6 data gates, 8/100 post-gate trades**, verdict `NOT READY — DATA GATES` on the
VPS / `NOT READY — FEED` in an isolated checkout).

**Duplicate `Trade_Num` #7 — root cause & fix:**

- Two genuine `SELL` trades on 2026-11-17 both carried `Trade_Num = 7` (entry `02:15` → `TP`
  `15:45`, equity `$225.78`; entry `21:15` → `SL` `21:45`, equity `$206.27`). Renumbered once
  on the VPS to `#7` and `#8` with every price, profit, and `Balance_After` link untouched.
- **Root cause (`journal.csv` + `engine.py`):** the engine restarted mid-trade at `2026-11-17
  09:41 UTC`. `load_trade_stats()` set `next_trade_num = max(Trade_Num) + 1 = 7` from the
  6-row closed ledger, then `restore_open_trade_from_status()` restored `current_trade_num = 7`
  from `status.json` *without* advancing `next_trade_num`. When `#7` closed at `15:45`,
  `next_trade_num` was still `7`, so the `21:15` entry emitted a second `#7`.
- **Fixed on this branch (code/tests/docs only — no tracked data files touched):**
  1. **P0 — `engine.py` single allocator & duplicate guard:** `_allocate_trade_num()` returns
     `max(next_trade_num, max_closed_in_trades_csv + 1)` and advances `next_trade_num` across
     every entry path (simulated, direct MT5, direct MT5 `None`-reconcile, Wine bridge, legacy
     restore fallback, startup broker reconcile). Both `restore_open_trade_from_status()` and
     every close/`log_trade()` force `next_trade_num >= max(next_trade_num, current_trade_num + 1,
     max_closed + 1)`. `log_trade()` fails closed on duplicate, non-increasing, invalid, or
     NUL-corrupted `Trade_Num` (journals `TRADE_NUM_DUPLICATE` / `TRADE_NUM_ORDER_ERROR` /
     `TRADE_NUM_ERROR`, appends nothing, never rewrites history). `migrate_trades_csv()` also
     leaves NUL-padded files untouched.
  2. **P0 — `tools/check_data.py`:** duplicate, missing, blank, non-positive, unparsable, and
     out-of-order `Trade_Num` values are now `FAIL` (exit 1, naming the offending numbers/lines)
     instead of `WARN`.
  3. **P1 — autosync liveness on `/readiness`:** `tools/autosync.sh` atomically writes a
     gitignored `autosync_heartbeat.json` (`HEARTBEAT_FILE`) on every run (via `EXIT` trap,
     recording `ts_utc`, `ts_epoch`, `status`, `exit_code`, `phase`, `push`, `deploy`, `notify`),
     and `dashboard.py` surfaces a read-only **Autosync last run age** card on `/readiness`
     (`STALE` when `> 45 min`, `NO HEARTBEAT` when absent, `WARN`/`ERROR`/`UNREADABLE` fail-closed).
  4. **P2 — `tools/feed_doctor.py` reconnect-churn advisory:** keeps `STALE` (exit 1) for real
     feed staleness and `BROKEN` (exit 2) for structural faults, while reporting elevated sidecar
     reconnect churn (`>= 2` reconnects over `>= 15 min` uptime, `> 1.00/h` — e.g. `1.29/h` with
     a 2-minute-old bar) as its own `reconnect_churn` / `advisories` advisory under `OK - feed
     flowing (reconnect churn advisory: ...)` (exit 0) instead of misclassifying a flowing feed
     as `STALE`.
  5. **Regressions:** `tests/test_trade_numbering.py` (simulated restart, all LIVE/bridge/orphan
     paths, duplicate/non-increasing/torn `log_trade` refusal, `check_data.py` FAIL checks),
     `tools/smoke_test.py` Scenario E/O/R extensions, `tests/test_autosync.py` heartbeat + churn
     integration, `tests/test_readiness.py` `/readiness` temp-file autosync age tests, and
     `tests/test_feed_doctor.py` churn advisory suite.

**At that review (2026-11-18):** no readiness gate was loosened and no live data was edited. Phase 2 continued from 8/100 post-gate trades (0/6 data gates). The VPS follow-ups then were to watch autosync, restart the dashboard after deployment if needed, inspect 24-hour sidecar reconnect logs, and consider `NOTIFY=alerts`.

### Re-review notes — 2026-12-01 (checkout-only review; no VPS access)

The checked-in evidence advanced since the 2026-11-18 note. I refreshed the HANDOFF snapshot; the following commands were run against this checkout. This does **not** verify `/opt/nasdaq` or current systemd/MT5 state.

| Check | Result | Reading |
|---|---|---|
| `repair_log.py --check` | CLEAN; 0 NUL bytes, trailing newline present | No repair was needed. |
| `check_data.py` | 0 failures, 3 warnings | 29 open-market gaps >45 min; 202 missing open-market M15 slots in 34 runs; 2 trades spanned unscheduled log gaps. Investigate on VPS; do not edit/backfill the ledger. |
| `handoff_check.py` | FRESH after `--update` | Snapshot now matches 2026-12-01 12:15 engine data; XM candles reach 12:30, with 0 local engine-lag bars. This is repository evidence only. |
| `.venv/bin/python -m unittest discover -s tests -v` | 103 passed, 0 skipped (Flask installed in ignored `.venv`) | Dashboard/readiness route regressions included. |
| `tools/smoke_test.py` | Scenarios A–S PASS | Offline/temp-directory coverage, not a broker session. |
| `tools/live_path_probe.py` | 11/11 PASS | Fake MT5 only; not an XM demo soak. |
| `live_readiness.py --spread 0.31` | 16/100 trades; 0/6 gates; net -$39.91; day-block probability 33.6%; recent gap 270 min | **NOT READY.** Use a refreshed measured cost; 16 trades are statistically inadequate. |
| `xm_quote_report.py` | 100% matched M15 parity; contract arithmetic passes; 16 quote-matched round trips: median $0.29, mean $0.31, p90 $0.37 | The report's $0.25 default understates this sample; commission/swap and full session coverage still need verification. |
| `backtest.py ... --spread 0.31` | 168 takeable; day-block probability 81% (<90%); cost cover 3.92x; top 5 trades 101% of net; second-half net -$0.14 | Historical-only; not a go-live substitute. |
| `feed_doctor.py` | `FILE_MISSING` for feed/heartbeat/warm-up files under `/opt/nasdaq` in this sandbox; checked-in quote witness reaches 12:29:30 and candle close 12:30 | Expected for an isolated checkout; not a verdict on the VPS. The actual host check remains P0. |

**Recommended next actions:**

1. On the actual VPS, run task 1.0 and the §6 ladder; check `mt5feed-nasdaq`, `nasdaq-engine`, autosync heartbeat/cron, warm-up files and fresh bar progression. Restart only if the live doctor/runbook identifies a dead or stopped sidecar.
2. Compare the 202 missing open-market slots (especially the recent 270/255-minute runs) with server journals and XM candles. Preserve the forward ledger; never backfill missing engine evidence.
3. Continue `FORWARD_TEST` only, recalculate with measured all-in round-trip cost, and accumulate evidence. Do not promote post-hoc slices from 16 trades into new gates/parameters. Keep `MT5_EXEC_ALLOW_REAL=0`; no broker demo round-trip or HALT-flatten test was performed here.

### Re-review notes — 2026-12-09 (checkout-only readiness refresh)

The checked-in evidence advanced from 16 to **22 closed post-gate trades**. I refreshed the HANDOFF snapshot and re-ran the ladder against this checkout. This does **not** verify `/opt/nasdaq`, systemd/MT5 state, autosync cron/heartbeat, or a broker demo.

| Check | Result | Reading |
|---|---|---|
| `repair_log.py --check` | CLEAN; 0 NUL bytes, trailing newline present | No repair was needed. |
| `check_data.py` | 0 failures, 3 warnings | 35 gaps >45 min; 273 missing open-market M15 slots in 42 runs; 3 trades spanned unscheduled gaps. Preserve the ledger and investigate on the VPS. |
| `handoff_check.py --update` / check | FRESH after refresh | Snapshot is 2026-12-09 18:00 UTC; 2,669 bars; XM candle close 18:15; zero local engine-lag bars. Repository evidence only. |
| `.venv/bin/python -m unittest discover -s tests -v` | 103 passed, 0 skipped | Flask 3.1.3 installed in the ignored `.venv`; dashboard/readiness regressions included. |
| `tools/smoke_test.py` | Scenarios A–S PASS | Offline/temp-directory coverage, not a broker session. |
| `tools/live_path_probe.py` | 11/11 PASS | Fake MT5 only; not an XM demo soak. |
| Dashboard Flask test client | `/`, `/readiness`, `/healthz` all HTTP 200 | Current checkout renders 0/6 data gates and fails closed on the missing local feed file. This is not the VPS service on `:6001`. |
| `live_readiness.py --spread 0.30` | 22/100 trades; 0/6 gates; net -$12.33; net/trade -$0.56; day-block probability 45.0%; worst recent gap 660 min | **NOT READY.** All six gates fail; 22 trades remain statistically inadequate. |
| `xm_quote_report.py` | 22 quote-matched trades: mean $0.30, median $0.29, p90 $0.36, max $0.39; measured-cost net -$12.37 | Contract arithmetic passes. M15 parity reports 2,668/2,669 in-range log bars matched (99.96%, displayed as 100.0%); the unmatched log bar is 2026-11-07 02:45 UTC. |
| `backtest.py ... --spread 0.30` | 176 takeable; day-block probability 86% (<90%); cost cover 4.90x; net +$205.87; top 5 trades 89% of net; second-half net +$43.65 | Historical-only; the edge gate still fails and this is not a go-live substitute. |
| `feed_doctor.py --data-dir "$PWD"` | `BROKEN - FILE_MISSING`; quote witness current | Expected in this isolated checkout: the feed/heartbeat/warm-up files are not checked in. It is not a verdict on the VPS. |

**Gap cross-check against the local XM candle snapshot:** of the 273 missing open-market forward-log slots, **242 are present in `xm_data/candles_m15.csv`** and **31 are absent from both** (the 2026-11-26 and 2026-11-27 runs). One forward-log bar, **2026-11-07 02:45 UTC**, has no matching XM candle. This local comparison does not establish root cause; server journals and service history are still required. Do not backfill any of these slots into `forward_test_log.csv`.

**Recommended next actions:**

1. On the actual VPS, run task 1.0 and the §6 ladder; check `mt5feed-nasdaq`, `nasdaq-engine`, autosync heartbeat/cron, warm-up files and fresh bar progression. Restart only if the live doctor/runbook identifies a dead or stopped sidecar.
2. Investigate the 273 missing open-market slots, especially the recent 660/330-minute runs and the 31 slots absent from both local logs, against VPS journals and XM collection history. Review the unmatched 2026-11-07 02:45 forward bar without rewriting it.
3. Continue `FORWARD_TEST` only, recalculate with measured all-in round-trip cost, and accumulate evidence. Do not promote post-hoc slices from 22 trades into new gates/parameters. Keep `MT5_EXEC_ALLOW_REAL=0`; no broker demo round-trip or HALT-flatten test was performed here.

---

## Phase 2 — Statistical Evidence (forward-test accumulation)

Goal: grow the post-gate evidence base so `tools/live_readiness.py` can pass its data gates.

**Evidence timeline:** the 2026-10-30 → 2026-11-02 outage permanently lost 53 open-market M15 bars; do not backfill them. The current checked-in forward log reaches **2026-12-09 18:00 UTC** (2,669 bars, 22 closed post-gate trades) and `xm_data/candles_m15.csv` reaches **18:15 UTC**. This is a repository snapshot, not live telemetry: task 1.0 must still be verified on `/opt/nasdaq`. At this snapshot, `live_readiness.py --spread 0.30` reports **0/6 gates**, net **-$12.33**, and a worst recent open-market gap of **660 min**; the 100-trade target starts from 22, not from a backfill. `check_data.py` reports 273 missing open-market slots in 42 runs and 35 gaps over 45 minutes; compare the gaps against VPS journals/XM feed without editing the forward ledger.

| # | Task | Command / Artifact | Acceptance |
|---|------|-------------------|------------|
| 2.1 | Keep `mt5feed-nasdaq` + `nasdaq-engine` healthy | `docs/NASDAQ-OPS.md` §3 verification ladder | `feed_doctor.py` → OK; no `STALE_FEED` outside market-quiet windows |
| 2.2 | Accumulate ≥ 100 post-gate closed trades | `trades.csv` (entries >= `GATES_DEPLOY`, 2026-10-24) | `live_readiness.py` reports n ≥ 100 post-gate trades |
| 2.3 | Run statistical edge report | `python3 tools/xm_quote_report.py`; `python3 tools/live_readiness.py --spread 0.30` (current snapshot mean; refresh the quote report first) | Gate 1 (sample) + Gate 2 (edge P ≥ 90%) moving toward PASS |
| 2.4 | Run historical backtest for context | `python3 tools/backtest.py xm_data/candles_m15.csv --spread 0.30` (current snapshot mean; refresh the quote report first) | XM M15 backtest completes; historical context only, not a forward-test substitute |
| 2.5 | Review losers & pressure | `tools/analyze_losers.py --spread 0.30`, `NASDAQ_DATA_DIR="$PWD" python3 tools/pressure_report.py` | No systematic failure mode; treat all 22-trade slices as descriptive, not a basis for parameter changes |

**Definition of done for Phase 2:** `live_readiness.py --spread 0.30` data gates trending to 6/6 PASS; no unexplained losing cluster.

---

## Phase 3 — Execution Soak (XM demo, real order path)

Goal: prove the LIVE order path end-to-end without risking real money.

| # | Task | Command / Artifact | Acceptance |
|---|------|-------------------|------------|
| 3.1 | Stage A: arm executor on demo | `docs/START-LEVER1.md` — `MT5_EXEC_ENABLED=1`, `MT5_EXEC_ALLOW_REAL=0`, `TRADING_MODE=LIVE`, XM demo | `tools/live_path_probe.py` 11/11 clean against demo |
| 3.2 | Stage B: 5–10 live demo round-trips | Same demo window | Demo fills match `trades.csv`/`status.json` signal flow; SL/TP reconciliation by `position_id` works |
| 3.3 | Stage C: parity review | Compare simulator vs demo fills (slippage, fill latency) | Parity within the measured round-trip cost and observed demo fill/latency distribution |
| 3.4 | Test kill switches | `touch /opt/nasdaq/HALT` → emergency flatten | Position flattens, new intents refused, `HALT` removal only after confirmed close |

**Definition of done for Phase 3:** Zero orphaned positions, zero duplicate orders, verified position-id reconciliation, tested HALT flatten.

---

## Phase 4 — Go-Live Gates (before `MT5_EXEC_ALLOW_REAL=1`)

All three must hold (from `docs/HANDOFF.md` §7):

| Gate | Source | Threshold |
|------|--------|-----------|
| Contract & Cost | `tools/xm_quote_report.py` | `calc_profit_usd_0.10lot_plus_100pts == 10.0`, `volume_min <= 0.10`, median spread ≤ 3.5 pts ($0.35 @ 0.10 lot), M15 parity OK |
| Statistical Edge | `tools/backtest.py` + `tools/live_readiness.py` | Day-block bootstrap P(net/trade > 0) ≥ 90%; break-even/assumed spread cover ≥ 2.0x |
| Execution Soak | `tools/live_path_probe.py` + XM Demo | Zero orphans, zero duplicates, SL/TP by position_id, HALT tested |

Plus the non-data checklist from `live_readiness.py` §8 (order path, spread profile, demo parity, kill switches, micro-live caps) — signed off by hand.

**Definition of done for Phase 4:** All 3 data gates PASS + non-data checklist signed → authorized to flip `MT5_EXEC_ALLOW_REAL=1` on a real-money XM account.

---

## Phase 5 — Micro-Live (real money, capped)

Goal: prove live economics at small size before scaling.

| # | Task | Cap |
|---|------|-----|
| 5.1 | Flip `MT5_EXEC_ALLOW_REAL=1` on real XM account | 0.10 lot only, weekday-only, max daily loss $15 / 3 SLs |
| 5.2 | Monitor daily | `dashboard.py` Readiness tab + `feed_doctor.py` each session |
| 5.3 | Review after N trades | Re-run `live_readiness.py` on live ledger; scale only if live P/L matches forward-test within spread |

---

## How to use this plan

- **Each session starts here.** Read Phase 1 status first, then pick the next incomplete task.
- **Do not edit live code on the server** — edit in this checkout, run `tools/smoke_test.py` + `tools/live_path_probe.py`, commit, push, let autosync deploy.
- **Refresh the HANDOFF snapshot** (`tools/handoff_check.py --update`) whenever ledger/config facts change, then commit.
- **Readiness tab** (`dashboard.py` → `/readiness`) is the single source of truth for "are we ready?" during any session.
