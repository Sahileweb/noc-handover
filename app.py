"""Flask API and NOC Web Console for Night Shift Handover."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict

from flask import Flask, Response, jsonify, request, send_from_directory
from flask_cors import CORS

from config import HANDOVER_REF, PipelineConfig
from pipeline import run_benchmark, run_pipeline

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("DATA_DIR", BASE_DIR / "data"))
OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", BASE_DIR / "output"))
STATIC_DIR = BASE_DIR / "static"

app = Flask(__name__, static_folder=str(STATIC_DIR), static_url_path="/static")
CORS(app)

# In-memory cache of processed artifacts for sub-millisecond reads
_CACHE: Dict[str, Any] = {}


def _clear_cache() -> None:
    _CACHE.clear()


def _load_artifact(name: str) -> dict | None:
    if name in _CACHE:
        return _CACHE[name]
    path = OUTPUT_DIR / f"{name}.json"
    if not path.exists():
        return None
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    _CACHE[name] = data
    return data


def _ensure_processed() -> bool:
    if (OUTPUT_DIR / "summary.json").exists():
        return True
    if (DATA_DIR / "kpi_5min.csv").exists() and (DATA_DIR / "cells.csv").exists() and (DATA_DIR / "maintenance.csv").exists():
        cfg = PipelineConfig(
            data_dir=str(DATA_DIR),
            output_dir=str(OUTPUT_DIR),
            workers=int(os.environ.get("PIPELINE_WORKERS", "4")),
        )
        run_pipeline(cfg, save_outputs=True)
        _clear_cache()
        return True
    return False


def api_json(payload: dict, status: int = 200) -> Response:
    """Return JSON response guaranteed to include top-level handover_ref."""
    body = dict(payload)
    body["handover_ref"] = HANDOVER_REF
    resp = jsonify(body)
    resp.status_code = status
    return resp


@app.after_request
def enforce_handover_ref(response: Response) -> Response:
    """Output contract addendum safeguard for every JSON document returned by the API."""
    if response.content_type and "application/json" in response.content_type:
        try:
            data = json.loads(response.get_data(as_text=True))
            if isinstance(data, dict) and data.get("handover_ref") != HANDOVER_REF:
                data["handover_ref"] = HANDOVER_REF
                response.set_data(json.dumps(data))
        except Exception:
            pass
    return response


@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return api_json({"error": "Not found", "detail": str(err)}, status=404)
    return send_from_directory(STATIC_DIR, "index.html")


@app.errorhandler(500)
def handle_500(err):
    return api_json({"error": "Internal server error", "detail": str(err)}, status=500)


@app.route("/")
def index():
    return send_from_directory(STATIC_DIR, "index.html")


@app.route("/api/health")
def health():
    has_data = _ensure_processed()
    return api_json(
        {
            "status": "ok",
            "has_data": has_data,
            "data_dir": str(DATA_DIR),
            "output_dir": str(OUTPUT_DIR),
        }
    )


@app.route("/api/summary")
def get_summary():
    if not _ensure_processed():
        return api_json({"error": "Dataset not loaded yet", "has_data": False}, status=404)
    summary = _load_artifact("summary")
    bench = _load_artifact("benchmark")
    payload = dict(summary)
    if bench:
        payload["benchmark"] = bench
    return api_json(payload)


@app.route("/api/incidents")
def get_incidents():
    if not _ensure_processed():
        return api_json({"error": "Dataset not loaded yet", "has_data": False}, status=404)
    data = _load_artifact("incidents")
    incidents = data["incidents"]

    inc_type = request.args.get("type", "").strip().lower()
    cluster = request.args.get("cluster", "").strip().upper()
    vendor = request.args.get("vendor", "").strip().upper()
    query = request.args.get("q", "").strip().lower()

    if inc_type == "planned":
        incidents = [i for i in incidents if i["planned"]]
    elif inc_type == "unplanned":
        incidents = [i for i in incidents if not i["planned"]]
    if cluster:
        incidents = [i for i in incidents if i["cluster"] == cluster]
    if vendor:
        incidents = [i for i in incidents if i["vendor"] == vendor]
    if query:
        incidents = [
            i
            for i in incidents
            if query in i["site_id"].lower()
            or query in i["incident_id"].lower()
            or any(query in c.lower() for c in i["cells"])
            or (i["ticket"] and query in i["ticket"].lower())
        ]

    return api_json(
        {
            "incidents": incidents,
            "total_matching": len(incidents),
            "maintenance_windows": data["maintenance_windows"],
        }
    )


@app.route("/api/sleeping-cells")
def get_sleeping_cells():
    if not _ensure_processed():
        return api_json({"error": "Dataset not loaded yet", "has_data": False}, status=404)
    data = _load_artifact("sleeping_cells")
    return api_json(data)


@app.route("/api/heatmap")
def get_heatmap():
    if not _ensure_processed():
        return api_json({"error": "Dataset not loaded yet", "has_data": False}, status=404)
    data = _load_artifact("heatmap")
    return api_json(data)


@app.route("/api/cell/<cell_id>")
def get_cell_detail(cell_id: str):
    if not _ensure_processed():
        return api_json({"error": "Dataset not loaded yet", "has_data": False}, status=404)
    detail_all = _load_artifact("cells_detail")
    cell = detail_all["cells"].get(cell_id)
    if not cell:
        return api_json({"error": f"Unknown cell_id: {cell_id}"}, status=404)
    return api_json({"cell": cell})


@app.route("/api/recompute", methods=["POST"])
def recompute_pipeline():
    if not (DATA_DIR / "kpi_5min.csv").exists():
        return api_json({"error": "Raw CSV files not found on server; upload CSVs first."}, status=400)
    overrides = request.get_json(silent=True) or {}
    summary = _load_artifact("summary")
    base_cfg = summary.get("config", {}) if summary else {}
    merged = {**base_cfg, **overrides}
    merged["data_dir"] = str(DATA_DIR)
    merged["output_dir"] = str(OUTPUT_DIR)
    cfg = PipelineConfig.from_dict(merged)
    new_summary = run_pipeline(cfg, save_outputs=True)
    _clear_cache()
    return api_json(new_summary)


@app.route("/api/benchmark", methods=["POST"])
def benchmark_pipeline():
    if not (DATA_DIR / "kpi_5min.csv").exists():
        return api_json({"error": "Raw CSV files not found on server."}, status=400)
    summary = _load_artifact("summary")
    base_cfg = summary.get("config", {}) if summary else {}
    cfg = PipelineConfig.from_dict({**base_cfg, "data_dir": str(DATA_DIR), "output_dir": str(OUTPUT_DIR)})
    bench = run_benchmark(cfg)
    _clear_cache()
    return api_json(bench)


@app.route("/api/upload", methods=["POST"])
def upload_dataset():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    for field_name, target_name in [
        ("kpi_5min", "kpi_5min.csv"),
        ("cells", "cells.csv"),
        ("maintenance", "maintenance.csv"),
    ]:
        f = request.files.get(field_name)
        if f and f.filename:
            f.save(str(DATA_DIR / target_name))

    missing = [n for n in ("kpi_5min.csv", "cells.csv", "maintenance.csv") if not (DATA_DIR / n).exists()]
    if missing:
        return api_json({"error": f"Missing required CSV files: {', '.join(missing)}"}, status=400)

    cfg = PipelineConfig(
        data_dir=str(DATA_DIR),
        output_dir=str(OUTPUT_DIR),
        workers=int(os.environ.get("PIPELINE_WORKERS", "4")),
    )
    summary = run_pipeline(cfg, save_outputs=True)
    _clear_cache()
    return api_json(summary)


if __name__ == "__main__":
    _ensure_processed()
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=False)
