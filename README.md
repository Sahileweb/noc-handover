RECEIPT: <paste>

# NOC Night Shift Handover — Streaming KPI Pipeline & Operations Console

Roll / Candidate: `233050 · Sahil Mundhe` · Output Contract `handover_ref`: `NOC-7775`

A streaming, bounded-memory, multi-worker telemetry pipeline and web operations console that ingests `kpi_5min.csv` line-by-line, deduplicates late/duplicate readings under a 2-hour event-time watermark, computes counter-based traffic, detects planned vs. unplanned site incidents, flags Day-2 sleeping cells with Day-1 baseline evidence, and serves an interactive 480×576 NOC heatmap console.

---

## 1. Clean-Clone Run Commands

```bash
# 1. Clone and enter the repository
git clone <your-repo-url>
cd digiplus

# 2. Install dependencies
pip install -r requirements.txt

# 3. Place the three assessment CSVs in data/ (excluded from Git)
#    data/kpi_5min.csv
#    data/cells.csv
#    data/maintenance.csv

# 4. Run the streaming pipeline (4 workers)
python pipeline.py --data-dir data --output-dir output --workers 4

# 5. Start the NOC Web Console & API (http://localhost:5000)
python app.py
```

Optional verification & tests:
```bash
python verify.py
python -m unittest discover -s tests -v
```

---

## 2. Data Dictionary Discrepancy & Per-Vendor Evidence

> **Dictionary (wrong):** `kpi_5min.prb_util` — *"ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*

Observed across all `271,427` non-empty clean readings:

| Vendor | Clean Samples | Raw Min | Raw Max | Raw Mean | Normalized Mean | Actual Format |
|---|---:|---:|---:|---:|---:|---|
| **ALPHA** | `123,898` | `0.0000` | `99.5000` | `41.8655` | `41.8655%` | Percentage (`0–100`) |
| **BRAVO** | `94,605` | `0.0000` | `99.5000` | `42.1626` | `42.1626%` | Percentage (`0–100`) |
| **CHARLIE** | `52,924` | `0.0000` | `0.9950` | `0.4214` | `42.1421%` | **Ratio (`0–1`)** |

**Fix applied:** Normalized only `CHARLIE` (`ratio_vendors = ["CHARLIE"]` in `config.py`) by multiplying by `100.0`.

---

## 3. Pipeline Benchmark (1, 2, and 4 Workers)

Measured on `data/kpi_5min.csv` (**278,306 rows**, ~18.6 MB, Windows `multiprocessing` spawn):

| Workers | Elapsed Time | Throughput (rows/sec) | Speedup vs 1w | Answers Identical |
|---:|---:|---:|---:|---|
| **1 worker** | `1.6970 s` | **164,001.8 rows/s** | `1.00×` | — |
| **2 workers** | `0.8233 s` | **338,033.8 rows/s** | `2.06×` | `Yes` |
| **4 workers** | `0.8325 s` | **334,288.3 rows/s** | `2.04×` | `Yes` |

**Why throughput plateaus at 2–4 workers:** For an 18.6 MB (`278,306`-row) file, a single producer process reading lines and routing by `site_id` plus Windows `multiprocessing` `spawn` startup and queue IPC overhead saturates around 2 workers; adding 2 more workers trades tiny per-worker CPU savings for extra process spawn and IPC serialization overhead.

---

## 4. Verification Results (`verify.py` & Unit Tests)

An independent `pandas` implementation ([verify.py](verify.py), sharing zero code with [pipeline.py](pipeline.py)) reproduces all 5 answers identically:

| Metric | `verify.py` (pandas) | `pipeline.py` | Match |
|---|---|---|---:|
| **A1 Clean readings** | `272773` | `272773` | **YES** |
| **A2 Total traffic (GB)** | `68853.51` | `68853.51` | **YES** |
| **A3 Unplanned incidents** | `17` | `17` | **YES** |
| **A4 Mean PRB (%)** | `42.02` | `42.02` | **YES** |
| **A5 Sleeping cells** | `MH3709-1,MH4437-1,MH4732-3,MH5596-1,MH8502-3,MH9259-2` | `MH3709-1,MH4437-1,MH4732-3,MH5596-1,MH8502-3,MH9259-2` | **YES** |

All 4 unit/integration tests in `tests/test_pipeline.py` also pass (`python -m unittest discover -s tests -v`), covering R3 ordering/gaps/restarts/duplicates, 2-hour watermark eviction, incident merging/window boundaries, and the `"handover_ref": "NOC-7775"` API contract.

---

## 5. What Was Cut / Tradeoffs

- **No external database or broker (e.g. Postgres / Kafka):** Used Python `multiprocessing` bounded queues for streaming and compact JSON artifacts in `output/` so evaluators can run everything with `pip install -r requirements.txt` and zero external services.
- **No frontend build toolchain (React / Vite):** Built the NOC Console with vanilla HTML5 `<canvas>` + CSS + ES6 JS so there is no `npm install` or build step required.
- **Single-day seasonal baseline for sleeping cells:** With 48 hours of history, Day 2 is compared against Day 1 at the same 5-minute time-of-day rather than a multi-week moving median; this cleanly separates the 6 planted daytime sleeping events (38–52 intervals) from normal overnight idle periods.
