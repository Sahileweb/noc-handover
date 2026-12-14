"""Independent pandas-based verification script for A1-A5 (no shared code with pipeline.py)."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd


def main() -> None:
    data_dir = Path("data")
    pipe_summary = json.loads(Path("output/summary.json").read_text(encoding="utf-8"))
    pa = pipe_summary["answers"]
    late_info = pipe_summary.get("late_merge")
    min_down = int(pipe_summary.get("config", {}).get("min_down_intervals", 2))

    kpi = pd.read_csv(data_dir / "kpi_5min.csv")
    if late_info and Path(late_info["late_file"]).exists():
        kpi_late = pd.read_csv(late_info["late_file"])
        kpi = pd.concat([kpi, kpi_late], ignore_index=True)
    cells = pd.read_csv(data_dir / "cells.csv")
    maint = pd.read_csv(data_dir / "maintenance.csv")

    # R1: Dedupe by highest ingest_seq
    clean = (
        kpi.sort_values("ingest_seq")
        .drop_duplicates(subset=["cell_id", "ts"], keep="last")
        .copy()
    )
    a1_clean = int(len(clean))

    # Sort by (cell_id, ts)
    clean["ts_dt"] = pd.to_datetime(clean["ts"], utc=True)
    clean = clean.sort_values(["cell_id", "ts_dt"]).reset_index(drop=True)

    # R3: Traffic from running counter with restart handling
    prev_dl = clean.groupby("cell_id")["dl_bytes_total"].shift(1)
    vol = clean["dl_bytes_total"].where(prev_dl.isna(), clean["dl_bytes_total"] - prev_dl)
    vol = vol.where(prev_dl.isna() | (clean["dl_bytes_total"] >= prev_dl), clean["dl_bytes_total"])
    vol = vol.where(~prev_dl.isna(), 0)
    clean["vol"] = vol.astype("int64")
    a2_traffic_gb = round(float(clean["vol"].sum()) / 1_000_000_000.0, 2)

    # R7: Per-vendor PRB normalisation (CHARLIE is 0..1 ratio; ALPHA & BRAVO are 0..100%)
    clean = clean.merge(cells[["cell_id", "site_id", "vendor"]], on="cell_id", how="left")
    prb = clean["prb_util"].astype(float)
    prb = prb.where(clean["vendor"] != "CHARLIE", prb * 100.0)
    a4_mean_prb = round(float(prb.dropna().mean()), 2)

    # R4, R5, R6: Down intervals, consecutive runs >= 2, site merge, planned check
    t0 = pd.Timestamp("2026-12-07T00:00:00Z")
    clean["slot"] = ((clean["ts_dt"] - t0).dt.total_seconds() // 300).astype(int)

    down = clean[clean["avail_sec"] == 0].sort_values(["cell_id", "slot"]).copy()
    down["run_id"] = (down.groupby("cell_id")["slot"].diff() != 1).cumsum()
    cell_runs = (
        down.groupby(["site_id", "cell_id", "run_id"])
        .agg(start_slot=("slot", "min"), end_slot=("slot", "max"), length=("slot", "count"))
        .reset_index()
    )
    cell_runs = cell_runs[cell_runs["length"] >= min_down].sort_values(["site_id", "start_slot", "end_slot"])

    # Merge overlapping runs per site
    site_incidents = []
    for site_id, grp in cell_runs.groupby("site_id", sort=True):
        cur_s, cur_e = None, None
        for _, r in grp.iterrows():
            s, e = int(r["start_slot"]), int(r["end_slot"])
            if cur_s is None:
                cur_s, cur_e = s, e
            elif s <= cur_e:
                cur_e = max(cur_e, e)
            else:
                site_incidents.append((site_id, cur_s, cur_e))
                cur_s, cur_e = s, e
        if cur_s is not None:
            site_incidents.append((site_id, cur_s, cur_e))

    maint["start_utc"] = pd.to_datetime(maint["start_ist"]).dt.tz_localize("Asia/Kolkata").dt.tz_convert("UTC")
    maint["end_utc"] = pd.to_datetime(maint["end_ist"]).dt.tz_localize("Asia/Kolkata").dt.tz_convert("UTC")

    unplanned = 0
    for site_id, s, e in site_incidents:
        inc_start = t0 + pd.Timedelta(minutes=5 * s)
        inc_end = t0 + pd.Timedelta(minutes=5 * (e + 1))
        w = maint[maint["site_id"] == site_id]
        is_planned = bool(((w["start_utc"] <= inc_start) & (w["end_utc"] >= inc_end)).any())
        if not is_planned:
            unplanned += 1
    a3_unplanned = unplanned

    # A5: Sleeping cell candidates (Day 2 slot >= 288 vs Day 1 slot - 288)
    d1 = clean[clean["slot"] < 288][["cell_id", "slot", "vol", "rrc_conn"]].rename(
        columns={"vol": "d1_vol", "rrc_conn": "d1_rrc"}
    )
    d2 = clean[clean["slot"] >= 288][["cell_id", "slot", "vol", "rrc_conn", "avail_sec"]].copy()
    d2["d1_slot"] = d2["slot"] - 288
    merged = d2.merge(d1, left_on=["cell_id", "d1_slot"], right_on=["cell_id", "slot"], how="inner", suffixes=("", "_y"))
    sleep_slots = merged[
        (merged["avail_sec"] > 0)
        & (merged["vol"] == 0)
        & (merged["rrc_conn"] == 0)
        & (merged["d1_vol"] > 0)
        & (merged["d1_rrc"] > 0)
    ].sort_values(["cell_id", "slot"])

    sleep_slots["run_id"] = (sleep_slots.groupby("cell_id")["slot"].diff() != 1).cumsum()
    sleep_runs = sleep_slots.groupby(["cell_id", "run_id"]).size().reset_index(name="length")
    sleeping_cells = sorted(sleep_runs[sleep_runs["length"] >= 12]["cell_id"].unique().tolist())
    a5_sleeping = ",".join(sleeping_cells)

    rows = [
        ("A1 Clean readings", a1_clean, pa["A1_clean_readings"]),
        ("A2 Total traffic (GB)", a2_traffic_gb, pa["A2_total_traffic_gb"]),
        ("A3 Unplanned incidents", a3_unplanned, pa["A3_unplanned_incidents"]),
        ("A4 Mean PRB (%)", a4_mean_prb, pa["A4_mean_prb_pct"]),
        ("A5 Sleeping cells", a5_sleeping, pa["A5_sleeping_cells"]),
    ]
    if "A6_total_traffic_gb" in pa:
        rows.append(("A6 Traffic after CR (GB)", a2_traffic_gb, pa["A6_total_traffic_gb"]))
    if "A7_unplanned_incidents" in pa:
        rows.append(("A7 Unplanned after CR", a3_unplanned, pa["A7_unplanned_incidents"]))

    print(f"{'Metric':<26} | {'verify.py (pandas)':<60} | {'pipeline.py':<60} | Match")
    print("-" * 160)
    all_ok = True
    for name, v_val, p_val in rows:
        match = v_val == p_val
        if not match:
            all_ok = False
        print(f"{name:<26} | {str(v_val):<60} | {str(p_val):<60} | {'YES' if match else 'NO'}")

    if not all_ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
