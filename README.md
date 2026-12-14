RECEIPT: <PASTE_RECEIPT_FROM_ASSESSMENT_PAGE_ON_LINE_1_BEFORE_SUBMITTING>

# NOC Night Shift Handover — Streaming KPI Pipeline & Operations Console

Roll / Candidate: `233050 · Sahil Mundhe` · Output Contract `handover_ref`: `NOC-7775`

A streaming, bounded-memory, multi-worker telemetry pipeline and web operations console that ingests `kpi_5min.csv` line-by-line, deduplicates late/duplicate readings under a 2-hour event-time watermark, computes counter-based traffic, detects planned vs. unplanned site incidents, flags Day-2 sleeping cells with Day-1 baseline evidence, and serves an interactive 480×576 NOC heatmap console.

---

## 1. Data Dictionary Discrepancy Found

> **Rule:** *"Trust the data. One line in the data dictionary is wrong."*

| Source | `kpi_5min.prb_util` |
|---|---|
| **Data Dictionary (wrong)** | *"ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."* |
| **Actual Data in `kpi_5min.csv`** | **ALPHA** (`0.0 – 99.5`) and **BRAVO** (`0.0 – 99.5`) send a **percentage (0–100)**. **CHARLIE** (`0.0 – 0.995`, max across all 93 CHARLIE cells is `0.9950`) sends a **ratio from 0 to 1**. |

**Fix applied:** Normalized only `CHARLIE` (`ratio_vendors = ["CHARLIE"]` in `config.py`) by multiplying by `100.0`, while leaving `ALPHA` and `BRAVO` as percentages. Leaving the dictionary unverified would have distorted Mean PRB (`33.89%` instead of the true `42.02%`).

---

## 2. Pipeline Throughput Benchmark (1 vs 4 Workers)

Measured with `python pipeline.py --benchmark` on `kpi_5min.csv` (**278,306 rows**, ~18.6 MB, Windows `multiprocessing` spawn):

| Workers | Elapsed Time | Throughput (rows/sec) | Speedup | Answers Identical |
|---:|---:|---:|---:|---|
| **1 worker** | `3.6840 s` | **75,545.2 rows/s** | `1.00×` | — |
| **4 workers** | `2.2534 s` | **123,503.7 rows/s** | **1.63×** | `true` |

### How Streaming & Workers Work
- The producer in [`pipeline.py`](pipeline.py) reads `kpi_5min.csv` **line-by-line** (never calling `read()`, `readlines()`, or loading the CSV into memory) and dispatches raw line batches partitioned deterministically by `site_id % workers` over bounded `multiprocessing.Queue`s (`maxsize=16`).
- Partitioning by `site_id` guarantees all 3 cells of a tower live on the same worker, so R1 (dedup), R2 (watermark), R3 (traffic counter), R4/R5 (site-level incident merging), R6 (maintenance window matching), R7 (PRB normalization), and sleeping-cell detection execute in parallel with zero cross-worker locking.
- Each worker maintains a **bounded 2-hour (24-interval) event-time watermark buffer** (`pending_slots`). As `global_max_slot` advances, finalized slots older than `2 hours` are evicted in strict time order and folded into incremental per-cell state.

---

## 3. Verified Answers (Baseline)

| # | Question | Value | Notes |
|---|---|---:|---|
| **A1** | Clean readings | `272773` | 278,306 streamed − 5,533 duplicate `(cell_id, ts)` rows (highest `ingest_seq` kept) |
| **A2** | Total traffic, GB | `68853.51` | `68,853,509,512,386` bytes (`1 GB = 1e9 B`), 88 counter restarts handled |
| **A3** | Unplanned incidents | `17` | 25 total site incidents: **8 planned** (inside IST→UTC maintenance windows), **17 unplanned**; 11 single-interval drops ignored |
| **A4** | Mean PRB, % | `42.02` | Over 271,427 non-empty clean readings (1,346 clean empty `prb_util` readings excluded; CHARLIE ×100) |
| **A5** | Sleeping cells | `MH3709-1,MH4437-1,MH4732-3,MH5596-1,MH8502-3,MH9259-2` | 6 cells on Day 2 (see Section 4) |

---

## 4. Sleeping Cell Detection Method

Sleeping cells are healthy (`avail_sec > 0`, typically `300`), yet carry zero downlink traffic (`dl_bytes_total` frozen, `vol == 0`, `rrc_conn == 0`, `prb_util` drops to ~1–3% background noise) during intervals when the cell is normally busy.

- To avoid false positives on low-traffic cells that are naturally quiet overnight (`~18:30–24:00 UTC`), [`pipeline.py`](pipeline.py) compares every **Day-2** interval (`slot >= 288`) against its **exact same time-of-day baseline on Day 1** (`slot - 288`).
- A cell is flagged only when it exhibits a contiguous Day-2 run of `>= 12` intervals (`>= 60 minutes`) with `avail_sec >= 1`, `vol == 0`, `rrc_conn == 0`, **while** the corresponding Day-1 intervals had active traffic (`vol >= 1` and `rrc_conn >= 1`).
- **Result:** All 6 planted Day-2 sleeping cells have contiguous silent runs of **38 to 52 intervals (190 to 260 minutes)** during peak daytime, whereas the next highest cell across all 480 cells is only 7 intervals.

---

## 5. How to Run

### Prerequisites
- Python 3.10+ (tested on Python 3.14.2)
- Place the assessment CSVs (`kpi_5min.csv`, `cells.csv`, `maintenance.csv`) in `./data/` (excluded from Git via `.gitignore`).

### Install & Run
```bash
pip install -r requirements.txt

# 1. Run the streaming pipeline (4 workers) and generate output/ artifacts
python pipeline.py --data-dir data --output-dir output --workers 4

# 2. Run 1-worker vs 4-worker benchmark
python pipeline.py --data-dir data --output-dir output --benchmark

# 3. Start the NOC Web Console & API (http://localhost:5000)
python app.py
```

### Run Unit & API Contract Tests
```bash
python -m unittest discover -s tests -v
```

### Deployment (Render / Gunicorn)
`Procfile` and `render.yaml` are included:
```bash
gunicorn app:app --bind 0.0.0.0:$PORT --workers 1 --threads 4 --timeout 120
```
If deployed without local CSV files in `data/`, open the console and use **Load CSVs** (or `POST /api/upload`) to stream and process the 3 CSV files directly.

---

## 6. Handling Change Requests (Without Starting Over)

All rules are centralized in [`config.py`](config.py) (`PipelineConfig`) and exposed via:
1. CLI `--config path/to/override.json`
2. Web Console **Change Request / Rules** modal
3. `POST /api/recompute` JSON endpoint

Configurable parameters include `workers`, `watermark_minutes`, `drop_beyond_watermark`, `gb_divisor`, `restart_mode`, `exclude_decommissioned`, `down_avail_threshold`, `min_down_intervals`, `site_merge_gap_intervals`, `maintenance_match_mode`, `ratio_vendors`, and `sleep_min_run_intervals`.

---

## 7. API Output Contract (`handover_ref`)

Every JSON document returned by the Flask API includes the top-level field `"handover_ref": "NOC-7775"`, enforced via `api_json()` and an `@app.after_request` safeguard in [`app.py`](app.py).

- `GET /api/health`
- `GET /api/summary`
- `GET /api/incidents` (`?type=planned|unplanned&cluster=...&vendor=...&q=...`)
- `GET /api/sleeping-cells`
- `GET /api/heatmap`
- `GET /api/cell/<cell_id>`
- `POST /api/recompute`
- `POST /api/benchmark`
- `POST /api/upload`

---

## 8. What Was Cut / Tradeoffs

- **No external database or message broker (e.g. Postgres / Kafka):** Used Python `multiprocessing` bounded queues for streaming and compact JSON artifacts in `output/` so evaluators can run everything with `pip install -r requirements.txt` and zero external services.
- **No frontend build toolchain (React / Vite):** Built the NOC Console with vanilla HTML5 `<canvas>` + CSS + ES6 JS so there is no `npm install` or build step required, while still rendering all 480 × 576 = 276,480 intervals smoothly with hover tooltips and Day-1/Day-2 comparison charts.
- **Single-day seasonal baseline for sleeping cells:** With 48 hours of history, Day 2 is compared against Day 1 at the same 5-minute time-of-day rather than a multi-week moving median; this cleanly separates the 6 planted daytime sleeping events (38–52 intervals) from normal overnight idle periods.
