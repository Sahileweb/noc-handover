"""Streaming, bounded-memory, multi-worker KPI pipeline for Night Shift Handover."""

from __future__ import annotations

import argparse
import csv
import json
import multiprocessing as mp
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from config import (
    DAY2_START_INDEX,
    FEED_START_UTC,
    HANDOVER_REF,
    INTERVAL_SECONDS,
    TOTAL_INTERVALS,
    PipelineConfig,
)

IST_TZ = timezone(timedelta(hours=5, minutes=30))
T0_UTC = datetime.fromisoformat(FEED_START_UTC.replace("Z", "+00:00"))


def parse_utc(ts_str: str) -> datetime:
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))


def parse_ist_to_utc(ist_str: str) -> datetime:
    return datetime.strptime(ist_str, "%Y-%m-%d %H:%M").replace(tzinfo=IST_TZ).astimezone(timezone.utc)


def slot_to_utc_str(slot: int) -> str:
    return (T0_UTC + timedelta(seconds=slot * INTERVAL_SECONDS)).strftime("%Y-%m-%dT%H:%M:%SZ")


def slot_to_ist_str(slot: int) -> str:
    dt = (T0_UTC + timedelta(seconds=slot * INTERVAL_SECONDS)).astimezone(IST_TZ)
    return dt.strftime("%Y-%m-%d %H:%M IST")


def load_cells(cells_path: Path) -> Dict[str, dict]:
    cells: Dict[str, dict] = {}
    with cells_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            dec_at = row.get("decommissioned_at", "").strip()
            dec_slot = None
            if dec_at:
                dec_slot = int((parse_utc(dec_at) - T0_UTC).total_seconds()) // INTERVAL_SECONDS
            cells[row["cell_id"]] = {
                "cell_id": row["cell_id"],
                "site_id": row["site_id"],
                "cluster": row["cluster"],
                "vendor": row["vendor"],
                "band_mhz": int(row["band_mhz"]),
                "status": row["status"],
                "decommissioned_at": dec_at,
                "decommissioned_slot": dec_slot,
            }
    return cells


def load_maintenance(maint_path: Path) -> List[dict]:
    windows: List[dict] = []
    with maint_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            start_utc = parse_ist_to_utc(row["start_ist"].strip())
            end_utc = parse_ist_to_utc(row["end_ist"].strip())
            windows.append(
                {
                    "ticket": row["ticket"].strip(),
                    "site_id": row["site_id"].strip(),
                    "activity": row["activity"].strip(),
                    "start_ist": row["start_ist"].strip(),
                    "end_ist": row["end_ist"].strip(),
                    "start_utc": start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "end_utc": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "start_ts": start_utc.timestamp(),
                    "end_ts": end_utc.timestamp(),
                }
            )
    return windows


def _worker_main(
    worker_id: int,
    in_queue: mp.Queue,
    out_queue: mp.Queue,
    cells_subset: Dict[str, dict],
    maint_by_site: Dict[str, List[dict]],
    col_idx: Dict[str, int],
    config_dict: dict,
) -> None:
    """Worker process owning a disjoint set of sites and their cells.

    Maintains a bounded event-time watermark buffer (R2) for deduplication (R1),
    then finalizes intervals in strict time order to compute traffic (R3),
    outages/incidents (R4-R6), PRB averages (R7), and sleeping-cell suspects.
    """
    cfg = PipelineConfig.from_dict(config_dict)
    watermark_slots = max(0, cfg.watermark_minutes // 5)
    ratio_vendors = set(cfg.ratio_vendors)

    col_idx_seq = col_idx["ingest_seq"]
    col_idx_ts = col_idx["ts"]
    col_idx_cid = col_idx["cell_id"]
    col_idx_dl = col_idx["dl_bytes_total"]
    col_idx_prb = col_idx["prb_util"]
    col_idx_rrc = col_idx["rrc_conn"]
    col_idx_drop = col_idx["drop_calls"]
    col_idx_att = col_idx["call_attempts"]
    col_idx_av = col_idx["avail_sec"]
    ts_slot_cache: Dict[str, int] = {}

    # Bounded watermark buffer: slot_idx -> {cell_id -> (seq, dl, prb_str, rrc, drops, attempts, avail)}
    pending_slots: Dict[int, Dict[str, Tuple[int, int, str, int, int, int, int]]] = defaultdict(dict)
    finalized_up_to = -1

    # Incremental per-cell streaming state
    prev_dl: Dict[str, Optional[int]] = {cid: None for cid in cells_subset}
    cell_traffic_bytes: Dict[str, int] = {cid: 0 for cid in cells_subset}
    cell_restarts: Dict[str, int] = {cid: 0 for cid in cells_subset}
    cell_prb_sum: Dict[str, float] = {cid: 0.0 for cid in cells_subset}
    cell_prb_cnt: Dict[str, int] = {cid: 0 for cid in cells_subset}
    cell_clean_cnt: Dict[str, int] = {cid: 0 for cid in cells_subset}

    # Incremental down-run tracking per cell (R4, R5)
    cur_down_start: Dict[str, Optional[int]] = {cid: None for cid in cells_subset}
    cur_down_end: Dict[str, Optional[int]] = {cid: None for cid in cells_subset}
    cell_down_runs: Dict[str, List[Tuple[int, int]]] = defaultdict(list)
    single_down_count = 0

    # Compact per-cell slot telemetry: slot -> (vol, prb_pct_or_None, rrc, avail, drops, attempts)
    cell_series: Dict[str, Dict[int, Tuple[int, Optional[float], int, int, int, int]]] = defaultdict(dict)
    raw_slots: Dict[str, Dict[int, Tuple[int, int, str, int, int, int, int]]] = defaultdict(dict)

    raw_rows_seen = 0
    dups_dropped = 0
    late_dropped = 0

    def finalize_slot(slot: int) -> None:
        nonlocal single_down_count
        slot_map = pending_slots.pop(slot, None)
        if not slot_map:
            return
        for cid, rec in slot_map.items():
            _, dl, prb_str, rrc, drops, attempts, avail = rec
            cmeta = cells_subset[cid]
            if cfg.exclude_decommissioned and cmeta["status"] == "decommissioned":
                continue

            cell_clean_cnt[cid] += 1

            # R3: Traffic delta with restart handling
            pdl = prev_dl[cid]
            if pdl is None:
                vol = 0 if cfg.first_reading_zero else dl
            elif dl >= pdl:
                vol = dl - pdl
            else:
                cell_restarts[cid] += 1
                vol = dl if cfg.restart_mode == "use_reading" else 0
            prev_dl[cid] = dl
            cell_traffic_bytes[cid] += vol

            # R7: PRB normalization (CHARLIE is ratio 0..1, ALPHA/BRAVO are 0..100%)
            prb_val: Optional[float] = None
            if prb_str != "":
                prb_val = float(prb_str)
                if cmeta["vendor"] in ratio_vendors:
                    prb_val *= 100.0
                cell_prb_sum[cid] += prb_val
                cell_prb_cnt[cid] += 1

            # R4 & R5: Consecutive down runs
            is_down = (avail < cfg.down_avail_threshold) if cfg.down_avail_operator == "<" else (avail <= cfg.down_avail_threshold)
            ds = cur_down_start[cid]
            de = cur_down_end[cid]
            if is_down:
                if ds is not None and de == slot - 1:
                    cur_down_end[cid] = slot
                else:
                    if ds is not None and de is not None:
                        if de - ds + 1 >= cfg.min_down_intervals:
                            cell_down_runs[cid].append((ds, de))
                        else:
                            single_down_count += 1
                    cur_down_start[cid] = slot
                    cur_down_end[cid] = slot
            else:
                if ds is not None and de is not None:
                    if de - ds + 1 >= cfg.min_down_intervals:
                        cell_down_runs[cid].append((ds, de))
                    else:
                        single_down_count += 1
                    cur_down_start[cid] = None
                    cur_down_end[cid] = None

            cell_series[cid][slot] = (vol, prb_val, rrc, avail, drops, attempts)
            raw_slots[cid][slot] = rec

    while True:
        msg = in_queue.get()
        if msg is None:
            break
        global_max_slot, raw_lines = msg
        for line in raw_lines:
            raw_rows_seen += 1
            parts = line.rstrip("\r\n").split(",")
            seq = int(parts[col_idx_seq])
            ts_str = parts[col_idx_ts]
            slot = ts_slot_cache.get(ts_str)
            if slot is None:
                slot = int((parse_utc(ts_str) - T0_UTC).total_seconds()) // INTERVAL_SECONDS
                ts_slot_cache[ts_str] = slot
            cid = parts[col_idx_cid]
            dl = int(parts[col_idx_dl])
            prb_str = parts[col_idx_prb]
            rrc = int(parts[col_idx_rrc])
            drops = int(parts[col_idx_drop])
            attempts = int(parts[col_idx_att])
            avail = int(parts[col_idx_av])

            if slot <= finalized_up_to:
                late_dropped += 1
                continue

            slot_map = pending_slots[slot]
            existing = slot_map.get(cid)
            if existing is None:
                slot_map[cid] = (seq, dl, prb_str, rrc, drops, attempts, avail)
            else:
                dups_dropped += 1
                replace = (
                    (cfg.duplicate_rule == "highest_seq" and seq > existing[0])
                    or (cfg.duplicate_rule == "lowest_seq" and seq < existing[0])
                    or (cfg.duplicate_rule == "latest_arrival_wins")
                )
                if replace:
                    slot_map[cid] = (seq, dl, prb_str, rrc, drops, attempts, avail)

        evict_until = global_max_slot - (watermark_slots + 1)
        if evict_until > finalized_up_to:
            ready = sorted(s for s in pending_slots.keys() if s <= evict_until)
            for s in ready:
                finalize_slot(s)
            finalized_up_to = evict_until

    # Flush remaining slots at EOF in strict time order
    for s in sorted(list(pending_slots.keys())):
        finalize_slot(s)

    # Flush any open down-runs
    for cid in cells_subset:
        ds = cur_down_start[cid]
        de = cur_down_end[cid]
        if ds is not None and de is not None:
            if de - ds + 1 >= cfg.min_down_intervals:
                cell_down_runs[cid].append((ds, de))
            else:
                single_down_count += 1

    # R5 & R6: Merge site incidents and classify planned vs unplanned
    by_site_runs: Dict[str, List[Tuple[int, int, str]]] = defaultdict(list)
    for cid, runs in cell_down_runs.items():
        sid = cells_subset[cid]["site_id"]
        for s, e in runs:
            by_site_runs[sid].append((s, e, cid))

    site_incidents: List[dict] = []
    planned_slots_by_cell: Dict[str, set] = defaultdict(set)
    unplanned_slots_by_cell: Dict[str, set] = defaultdict(set)

    for sid, runs in sorted(by_site_runs.items()):
        runs.sort()
        merged: List[Tuple[int, int, set]] = []
        if cfg.merge_site_incidents:
            cs, ce, cset = runs[0][0], runs[0][1], {runs[0][2]}
            for s, e, cid in runs[1:]:
                if s <= ce + cfg.site_merge_gap_intervals:
                    ce = max(ce, e)
                    cset.add(cid)
                else:
                    merged.append((cs, ce, cset))
                    cs, ce, cset = s, e, {cid}
            merged.append((cs, ce, cset))
        else:
            for s, e, cid in runs:
                merged.append((s, e, {cid}))

        site_windows = maint_by_site.get(sid, [])
        for s, e, cset in merged:
            inc_start_dt = T0_UTC + timedelta(seconds=s * INTERVAL_SECONDS)
            inc_end_dt = T0_UTC + timedelta(seconds=(e + 1) * INTERVAL_SECONDS)
            inc_start_ts = inc_start_dt.timestamp()
            inc_end_ts = inc_end_dt.timestamp()

            matched_ticket = None
            matched_activity = None
            for w in site_windows:
                if cfg.maintenance_match_mode == "any_overlap":
                    ok = inc_start_ts < w["end_ts"] and inc_end_ts > w["start_ts"]
                else:
                    ok = inc_start_ts >= w["start_ts"] and inc_end_ts <= w["end_ts"]
                if ok:
                    matched_ticket = w["ticket"]
                    matched_activity = w["activity"]
                    break

            is_planned = matched_ticket is not None
            first_cell = cells_subset[sorted(cset)[0]]
            site_incidents.append(
                {
                    "site_id": sid,
                    "cluster": first_cell["cluster"],
                    "vendor": first_cell["vendor"],
                    "cells": sorted(cset),
                    "start_slot": s,
                    "end_slot": e,
                    "intervals": e - s + 1,
                    "duration_minutes": (e - s + 1) * 5,
                    "start_utc": inc_start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "end_utc": inc_end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "start_ist": inc_start_dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M IST"),
                    "end_ist": inc_end_dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M IST"),
                    "planned": is_planned,
                    "ticket": matched_ticket,
                    "activity": matched_activity,
                }
            )
            for cid in cset:
                for ds_i, de_i in cell_down_runs[cid]:
                    if ds_i >= s and de_i <= e:
                        target = planned_slots_by_cell[cid] if is_planned else unplanned_slots_by_cell[cid]
                        for slot_i in range(ds_i, de_i + 1):
                            target.add(slot_i)

    # Sleeping cell detection: Day 2 (288..575) vs Day 1 baseline at same time-of-day (slot - 288)
    sleeping_suspects: List[dict] = []
    sleeping_slots_by_cell: Dict[str, set] = defaultdict(set)

    for cid in sorted(cells_subset.keys()):
        cmeta = cells_subset[cid]
        if cfg.exclude_decommissioned and cmeta["status"] == "decommissioned":
            continue
        series = cell_series[cid]
        best_len = 0
        best_start = -1
        best_end = -1
        cur_s: Optional[int] = None
        cur_len = 0

        for slot in range(DAY2_START_INDEX, TOTAL_INTERVALS):
            d2 = series.get(slot)
            d1 = series.get(slot - DAY2_START_INDEX)
            is_sleep_slot = (
                d2 is not None
                and d1 is not None
                and d2[3] >= cfg.sleep_min_avail_sec
                and d2[0] <= cfg.sleep_max_vol_bytes
                and d2[2] == 0
                and d1[0] >= cfg.sleep_min_day1_vol_bytes
                and d1[2] >= cfg.sleep_min_day1_rrc
            )
            if is_sleep_slot:
                if cur_s is None:
                    cur_s = slot
                    cur_len = 1
                else:
                    cur_len += 1
                if cur_len > best_len:
                    best_len = cur_len
                    best_start = cur_s
                    best_end = slot
            else:
                cur_s = None
                cur_len = 0

        if best_len >= cfg.sleep_min_run_intervals:
            for sl in range(best_start, best_end + 1):
                sleeping_slots_by_cell[cid].add(sl)

            d1_win_bytes = sum(series[s - DAY2_START_INDEX][0] for s in range(best_start, best_end + 1))
            d2_win_bytes = sum(series[s][0] for s in range(best_start, best_end + 1))
            d1_win_rrc = sum(series[s - DAY2_START_INDEX][2] for s in range(best_start, best_end + 1)) / best_len
            d2_win_rrc = sum(series[s][2] for s in range(best_start, best_end + 1)) / best_len
            d1_prbs = [series[s - DAY2_START_INDEX][1] for s in range(best_start, best_end + 1) if series[s - DAY2_START_INDEX][1] is not None]
            d2_prbs = [series[s][1] for s in range(best_start, best_end + 1) if series[s][1] is not None]
            d1_total = sum(series[s][0] for s in series if s < DAY2_START_INDEX)
            d2_total = sum(series[s][0] for s in series if s >= DAY2_START_INDEX)

            sleeping_suspects.append(
                {
                    "cell_id": cid,
                    "site_id": cmeta["site_id"],
                    "cluster": cmeta["cluster"],
                    "vendor": cmeta["vendor"],
                    "band_mhz": cmeta["band_mhz"],
                    "start_slot": best_start,
                    "end_slot": best_end,
                    "intervals": best_len,
                    "duration_minutes": best_len * 5,
                    "start_utc": slot_to_utc_str(best_start),
                    "end_utc": slot_to_utc_str(best_end + 1),
                    "start_ist": slot_to_ist_str(best_start),
                    "end_ist": slot_to_ist_str(best_end + 1),
                    "day1_window_gb": round(d1_win_bytes / cfg.gb_divisor, 3),
                    "day2_window_gb": round(d2_win_bytes / cfg.gb_divisor, 3),
                    "day1_window_avg_rrc": round(d1_win_rrc, 1),
                    "day2_window_avg_rrc": round(d2_win_rrc, 1),
                    "day1_window_avg_prb": round(sum(d1_prbs) / len(d1_prbs), 2) if d1_prbs else None,
                    "day2_window_avg_prb": round(sum(d2_prbs) / len(d2_prbs), 2) if d2_prbs else None,
                    "day1_total_gb": round(d1_total / cfg.gb_divisor, 2),
                    "day2_total_gb": round(d2_total / cfg.gb_divisor, 2),
                    "day1_window_series_mb": [round(series[s - DAY2_START_INDEX][0] / 1_000_000.0, 2) for s in range(best_start, best_end + 1)],
                    "day2_window_series_mb": [round(series[s][0] / 1_000_000.0, 2) for s in range(best_start, best_end + 1)],
                }
            )

    # Build compact heatmap state string and per-cell detail arrays
    heatmap_rows: List[dict] = []
    cells_detail: Dict[str, dict] = {}
    for cid in sorted(cells_subset.keys()):
        cmeta = cells_subset[cid]
        series = cell_series[cid]
        dec_slot = cmeta["decommissioned_slot"]
        p_slots = planned_slots_by_cell.get(cid, set())
        u_slots = unplanned_slots_by_cell.get(cid, set())
        s_slots = sleeping_slots_by_cell.get(cid, set())

        chars: List[str] = []
        vol_mb_arr: List[Optional[float]] = []
        prb_arr: List[Optional[float]] = []
        rrc_arr: List[Optional[int]] = []
        avail_arr: List[Optional[int]] = []

        for slot in range(TOTAL_INTERVALS):
            rec = series.get(slot)
            if rec is None:
                if dec_slot is not None and slot >= dec_slot:
                    chars.append("D")
                else:
                    chars.append("M")
                vol_mb_arr.append(None)
                prb_arr.append(None)
                rrc_arr.append(None)
                avail_arr.append(None)
            else:
                vol, prb_val, rrc, avail, _, _ = rec
                if slot in p_slots:
                    chars.append("P")
                elif slot in u_slots or avail <= cfg.down_avail_threshold:
                    chars.append("R")
                elif slot in s_slots:
                    chars.append("S")
                else:
                    chars.append("G")
                vol_mb_arr.append(round(vol / 1_000_000.0, 3))
                prb_arr.append(round(prb_val, 2) if prb_val is not None else None)
                rrc_arr.append(rrc)
                avail_arr.append(avail)

        heatmap_rows.append(
            {
                "cell_id": cid,
                "site_id": cmeta["site_id"],
                "cluster": cmeta["cluster"],
                "vendor": cmeta["vendor"],
                "band_mhz": cmeta["band_mhz"],
                "status": cmeta["status"],
                "total_gb": round(cell_traffic_bytes[cid] / cfg.gb_divisor, 3),
                "mean_prb": round(cell_prb_sum[cid] / cell_prb_cnt[cid], 2) if cell_prb_cnt[cid] else None,
                "is_sleeping": cid in sleeping_slots_by_cell,
                "states": "".join(chars),
            }
        )
        cells_detail[cid] = {
            **cmeta,
            "clean_readings": cell_clean_cnt[cid],
            "restarts": cell_restarts[cid],
            "total_gb": round(cell_traffic_bytes[cid] / cfg.gb_divisor, 3),
            "mean_prb": round(cell_prb_sum[cid] / cell_prb_cnt[cid], 2) if cell_prb_cnt[cid] else None,
            "vol_mb": vol_mb_arr,
            "prb_pct": prb_arr,
            "rrc_conn": rrc_arr,
            "avail_sec": avail_arr,
        }

    out_queue.put(
        {
            "worker_id": worker_id,
            "raw_rows_seen": raw_rows_seen,
            "dups_dropped": dups_dropped,
            "late_dropped": late_dropped,
            "clean_readings": sum(cell_clean_cnt.values()),
            "total_bytes": sum(cell_traffic_bytes.values()),
            "total_restarts": sum(cell_restarts.values()),
            "prb_sum": sum(cell_prb_sum.values()),
            "prb_count": sum(cell_prb_cnt.values()),
            "single_down_count": single_down_count,
            "site_incidents": site_incidents,
            "sleeping_suspects": sleeping_suspects,
            "heatmap_rows": heatmap_rows,
            "cells_detail": cells_detail,
            "raw_slots": dict(raw_slots),
        }
    )


def run_pipeline(config: PipelineConfig, save_outputs: bool = True) -> dict:
    """Stream kpi_5min.csv row-by-row through W worker processes and merge results."""
    t_start = time.perf_counter()
    data_dir = Path(config.data_dir)
    cells = load_cells(data_dir / "cells.csv")
    maint_windows = load_maintenance(data_dir / "maintenance.csv")

    maint_by_site: Dict[str, List[dict]] = defaultdict(list)
    for w in maint_windows:
        maint_by_site[w["site_id"]].append(w)

    # Partition sites deterministically across workers
    num_workers = max(1, int(config.workers))
    sites = sorted({c["site_id"] for c in cells.values()})
    site_to_worker = {sid: idx % num_workers for idx, sid in enumerate(sites)}

    cells_by_worker: List[Dict[str, dict]] = [{} for _ in range(num_workers)]
    for cid, cmeta in cells.items():
        cells_by_worker[site_to_worker[cmeta["site_id"]]][cid] = cmeta

    in_queues: List[mp.Queue] = [mp.Queue(maxsize=config.queue_maxsize) for _ in range(num_workers)]
    out_queue: mp.Queue = mp.Queue()
    config_dict = config.to_dict()

    kpi_path = Path(config.kpi_file) if config.kpi_file else (data_dir / "kpi_5min.csv")
    ts_slot_cache: Dict[str, int] = {}
    cell_worker_cache = {cid: site_to_worker[cmeta["site_id"]] for cid, cmeta in cells.items()}
    buffers: List[List[str]] = [[] for _ in range(num_workers)]

    total_rows_streamed = 0
    global_max_slot = 0
    procs: List[mp.Process] = []

    with kpi_path.open("r", encoding="utf-8") as f:
        header_line = f.readline()
        header = header_line.rstrip("\r\n").split(",")
        idx_map = {name: i for i, name in enumerate(header)}
        i_ts = idx_map["ts"]
        i_cid = idx_map["cell_id"]

        for wid in range(num_workers):
            p = mp.Process(
                target=_worker_main,
                args=(wid, in_queues[wid], out_queue, cells_by_worker[wid], dict(maint_by_site), idx_map, config_dict),
            )
            p.start()
            procs.append(p)

        maxsplit_hdr = max(i_ts, i_cid) + 1
        for line in f:
            if not line.strip():
                continue
            total_rows_streamed += 1
            parts = line.split(",", maxsplit_hdr)
            ts_str = parts[i_ts]
            slot = ts_slot_cache.get(ts_str)
            if slot is None:
                slot = int((parse_utc(ts_str) - T0_UTC).total_seconds()) // INTERVAL_SECONDS
                ts_slot_cache[ts_str] = slot
            if slot > global_max_slot:
                global_max_slot = slot

            cid = parts[i_cid]
            wid = cell_worker_cache[cid]
            buffers[wid].append(line)
            if len(buffers[wid]) >= config.batch_size:
                in_queues[wid].put((global_max_slot, buffers[wid]))
                buffers[wid] = []

    for wid in range(num_workers):
        if buffers[wid]:
            in_queues[wid].put((global_max_slot, buffers[wid]))
        in_queues[wid].put(None)

    worker_results = [out_queue.get() for _ in range(num_workers)]
    for p in procs:
        p.join()

    elapsed_sec = max(1e-6, time.perf_counter() - t_start)

    # Merge worker outputs
    clean_readings = sum(r["clean_readings"] for r in worker_results)
    dups_dropped = sum(r["dups_dropped"] for r in worker_results)
    late_dropped = sum(r["late_dropped"] for r in worker_results)
    total_bytes = sum(r["total_bytes"] for r in worker_results)
    total_restarts = sum(r["total_restarts"] for r in worker_results)
    prb_sum = sum(r["prb_sum"] for r in worker_results)
    prb_count = sum(r["prb_count"] for r in worker_results)
    single_down_count = sum(r["single_down_count"] for r in worker_results)

    all_incidents: List[dict] = []
    all_sleeping: List[dict] = []
    heatmap_rows: List[dict] = []
    cells_detail: Dict[str, dict] = {}
    all_raw_slots: Dict[str, Dict[int, Tuple[int, int, str, int, int, int, int]]] = {}
    for r in worker_results:
        all_incidents.extend(r["site_incidents"])
        all_sleeping.extend(r["sleeping_suspects"])
        heatmap_rows.extend(r["heatmap_rows"])
        cells_detail.update(r["cells_detail"])
        all_raw_slots.update(r["raw_slots"])

    all_incidents.sort(key=lambda x: (x["start_slot"], x["site_id"]))
    for idx, inc in enumerate(all_incidents, start=1):
        inc["incident_id"] = f"INC-{idx:03d}"

    all_sleeping.sort(key=lambda x: (-x["intervals"], x["cell_id"]))
    heatmap_rows.sort(key=lambda x: x["cell_id"])

    planned_incidents = [i for i in all_incidents if i["planned"]]
    unplanned_incidents = [i for i in all_incidents if not i["planned"]]
    matched_tickets = {i["ticket"] for i in planned_incidents if i["ticket"]}
    maint_enriched = [
        {
            "ticket": w["ticket"],
            "site_id": w["site_id"],
            "activity": w["activity"],
            "start_ist": w["start_ist"],
            "end_ist": w["end_ist"],
            "start_utc": w["start_utc"],
            "end_utc": w["end_utc"],
            "work_occurred": w["ticket"] in matched_tickets,
        }
        for w in maint_windows
    ]

    total_traffic_gb = round(total_bytes / config.gb_divisor, 2)
    mean_prb_pct = round(prb_sum / prb_count, 2) if prb_count else 0.0
    rows_per_sec = round(total_rows_streamed / elapsed_sec, 1)

    # Hourly network traffic + PRB trend for console overview chart
    hourly_stats = []
    for h in range(48):
        s0 = h * 12
        s1 = s0 + 12
        h_bytes = 0.0
        h_prb_sum = 0.0
        h_prb_cnt = 0
        h_down = 0
        for cdet in cells_detail.values():
            for sl in range(s0, s1):
                v = cdet["vol_mb"][sl]
                if v is not None:
                    h_bytes += v
                p = cdet["prb_pct"][sl]
                if p is not None:
                    h_prb_sum += p
                    h_prb_cnt += 1
                av = cdet["avail_sec"][sl]
                if av is not None and av <= config.down_avail_threshold:
                    h_down += 1
        hourly_stats.append(
            {
                "hour_index": h,
                "label_utc": slot_to_utc_str(s0)[5:16].replace("T", " "),
                "traffic_gb": round(h_bytes / 1000.0, 2),
                "mean_prb_pct": round(h_prb_sum / h_prb_cnt, 2) if h_prb_cnt else 0.0,
                "down_cell_intervals": h_down,
            }
        )

    summary = {
        "handover_ref": HANDOVER_REF,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "answers": {
            "A1_clean_readings": clean_readings,
            "A2_total_traffic_gb": total_traffic_gb,
            "A3_unplanned_incidents": len(unplanned_incidents),
            "A4_mean_prb_pct": mean_prb_pct,
            "A5_sleeping_cells": ",".join(sorted(s["cell_id"] for s in all_sleeping)),
        },
        "stats": {
            "raw_rows_streamed": total_rows_streamed,
            "duplicates_dropped": dups_dropped,
            "late_dropped": late_dropped,
            "clean_readings": clean_readings,
            "total_traffic_bytes": total_bytes,
            "total_traffic_gb": total_traffic_gb,
            "counter_restarts": total_restarts,
            "mean_prb_pct": mean_prb_pct,
            "prb_samples": prb_count,
            "total_cells": len(cells),
            "active_cells": sum(1 for c in cells.values() if c["status"] == "active"),
            "decommissioned_cells": sum(1 for c in cells.values() if c["status"] != "active"),
            "total_sites": len(sites),
            "total_incidents": len(all_incidents),
            "planned_incidents": len(planned_incidents),
            "unplanned_incidents": len(unplanned_incidents),
            "single_down_intervals_ignored": single_down_count,
            "sleeping_cells_count": len(all_sleeping),
            "maintenance_windows_total": len(maint_windows),
            "maintenance_windows_with_outage": len(matched_tickets),
        },
        "dictionary_errata": {
            "column": "kpi_5min.prb_util",
            "documented": "ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1.",
            "observed_in_data": "ALPHA (0-99.5) and BRAVO (0-99.5) send a percentage; CHARLIE (0-0.995) sends a ratio from 0 to 1.",
            "action_taken": "Normalized CHARLIE prb_util by multiplying by 100.0 (configurable via ratio_vendors).",
        },
        "performance": {
            "workers": num_workers,
            "elapsed_seconds": round(elapsed_sec, 4),
            "rows_per_second": rows_per_sec,
        },
        "hourly_stats": hourly_stats,
        "config": config_dict,
    }

    if save_outputs:
        out_dir = Path(config.output_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        with (out_dir / "summary.json").open("w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)
        with (out_dir / "incidents.json").open("w", encoding="utf-8") as f:
            json.dump(
                {
                    "handover_ref": HANDOVER_REF,
                    "incidents": all_incidents,
                    "maintenance_windows": maint_enriched,
                },
                f,
                indent=2,
            )
        with (out_dir / "sleeping_cells.json").open("w", encoding="utf-8") as f:
            json.dump(
                {
                    "handover_ref": HANDOVER_REF,
                    "sleeping_cells": all_sleeping,
                    "method": {
                        "description": "Compares Day-2 intervals (slot >= 288) against the exact same time-of-day baseline on Day 1 (slot - 288).",
                        "criteria": (
                            f"Contiguous run >= {config.sleep_min_run_intervals} intervals ({config.sleep_min_run_intervals * 5} min) "
                            f"where avail_sec >= {config.sleep_min_avail_sec}, traffic <= {config.sleep_max_vol_bytes} B, rrc_conn == 0, "
                            f"while Day-1 counterpart carried >= {config.sleep_min_day1_vol_bytes} B and >= {config.sleep_min_day1_rrc} RRC users."
                        ),
                    },
                },
                f,
                indent=2,
            )
        with (out_dir / "heatmap.json").open("w", encoding="utf-8") as f:
            json.dump(
                {
                    "handover_ref": HANDOVER_REF,
                    "total_intervals": TOTAL_INTERVALS,
                    "day2_start_index": DAY2_START_INDEX,
                    "feed_start_utc": FEED_START_UTC,
                    "rows": heatmap_rows,
                },
                f,
            )
        with (out_dir / "cells_detail.json").open("w", encoding="utf-8") as f:
            json.dump({"handover_ref": HANDOVER_REF, "cells": cells_detail}, f)
        with (out_dir / "state.json").open("w", encoding="utf-8") as f:
            json.dump(
                {
                    "handover_ref": HANDOVER_REF,
                    "raw_slots": {cid: {str(sl): list(v) for sl, v in smap.items()} for cid, smap in all_raw_slots.items()},
                },
                f,
            )
        if not (out_dir / "baseline_summary.json").exists():
            with (out_dir / "baseline_summary.json").open("w", encoding="utf-8") as f:
                json.dump(summary, f, indent=2)

    return summary


def run_benchmark(config: PipelineConfig) -> dict:
    """Measure rows/sec with 1 worker vs 4 workers and verify identical outputs."""
    cfg1 = PipelineConfig.from_dict({**config.to_dict(), "workers": 1})
    cfg4 = PipelineConfig.from_dict({**config.to_dict(), "workers": 4})

    res1 = run_pipeline(cfg1, save_outputs=False)
    res4 = run_pipeline(cfg4, save_outputs=True)

    assert res1["answers"] == res4["answers"], f"Mismatch 1w vs 4w: {res1['answers']} != {res4['answers']}"

    bench = {
        "handover_ref": HANDOVER_REF,
        "rows_streamed": res4["stats"]["raw_rows_streamed"],
        "workers_1": res1["performance"],
        "workers_4": res4["performance"],
        "speedup": round(res4["performance"]["rows_per_second"] / res1["performance"]["rows_per_second"], 2),
        "answers_identical": True,
    }
    out_dir = Path(config.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    with (out_dir / "benchmark.json").open("w", encoding="utf-8") as f:
        json.dump(bench, f, indent=2)
    return bench


def merge_late_file(late_path: Path, config: PipelineConfig) -> dict:
    """Stream kpi_late.csv into persisted output/state.json without re-reading kpi_5min.csv."""
    t_start = time.perf_counter()
    data_dir = Path(config.data_dir)
    out_dir = Path(config.output_dir)
    state_path = out_dir / "state.json"
    if not state_path.exists():
        raise FileNotFoundError(f"Persisted state not found at {state_path}; run main pipeline first.")

    cells = load_cells(data_dir / "cells.csv")
    maint_windows = load_maintenance(data_dir / "maintenance.csv")
    maint_by_site: Dict[str, List[dict]] = defaultdict(list)
    for w in maint_windows:
        maint_by_site[w["site_id"]].append(w)

    with state_path.open("r", encoding="utf-8") as f:
        state_data = json.load(f)
    raw_slots: Dict[str, Dict[int, list]] = {
        cid: {int(sl): vals for sl, vals in smap.items()}
        for cid, smap in state_data["raw_slots"].items()
    }

    late_rows_read = 0
    filled_gaps = 0
    replaced_existing = 0
    ignored_lower_seq = 0
    affected_cells: set = set()
    ts_slot_cache: Dict[str, int] = {}

    with late_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        idx_map = {name: i for i, name in enumerate(header)}
        i_seq = idx_map["ingest_seq"]
        i_ts = idx_map["ts"]
        i_cid = idx_map["cell_id"]
        i_dl = idx_map["dl_bytes_total"]
        i_prb = idx_map["prb_util"]
        i_rrc = idx_map["rrc_conn"]
        i_drop = idx_map["drop_calls"]
        i_att = idx_map["call_attempts"]
        i_av = idx_map["avail_sec"]

        for row in reader:
            if not row:
                continue
            late_rows_read += 1
            ts_str = row[i_ts]
            slot = ts_slot_cache.get(ts_str)
            if slot is None:
                slot = int((parse_utc(ts_str) - T0_UTC).total_seconds()) // INTERVAL_SECONDS
                ts_slot_cache[ts_str] = slot
            cid = row[i_cid]
            seq = int(row[i_seq])
            rec = [
                seq,
                int(row[i_dl]),
                row[i_prb],
                int(row[i_rrc]),
                int(row[i_drop]),
                int(row[i_att]),
                int(row[i_av]),
            ]
            c_slots = raw_slots.setdefault(cid, {})
            existing = c_slots.get(slot)
            if existing is None:
                c_slots[slot] = rec
                filled_gaps += 1
                affected_cells.add(cid)
            else:
                replace = (
                    (config.duplicate_rule == "highest_seq" and seq > existing[0])
                    or (config.duplicate_rule == "lowest_seq" and seq < existing[0])
                    or (config.duplicate_rule == "latest_arrival_wins")
                )
                if replace:
                    c_slots[slot] = rec
                    replaced_existing += 1
                    affected_cells.add(cid)
                else:
                    ignored_lower_seq += 1

    ratio_vendors = set(config.ratio_vendors)
    total_bytes = 0
    total_restarts = 0
    prb_sum = 0.0
    prb_count = 0
    clean_readings = 0
    single_down_count = 0

    cell_down_runs: Dict[str, List[Tuple[int, int]]] = defaultdict(list)
    cell_series: Dict[str, Dict[int, Tuple[int, Optional[float], int, int, int, int]]] = defaultdict(dict)
    cell_traffic_bytes: Dict[str, int] = {}
    cell_restarts: Dict[str, int] = {}
    cell_prb_sum: Dict[str, float] = {}
    cell_prb_cnt: Dict[str, int] = {}
    cell_clean_cnt: Dict[str, int] = {}

    for cid in sorted(cells.keys()):
        cmeta = cells[cid]
        c_slots = raw_slots.get(cid, {})
        prev_dl: Optional[int] = None
        c_bytes = 0
        c_rest = 0
        c_prb_s = 0.0
        c_prb_c = 0
        c_clean = 0
        ds: Optional[int] = None
        de: Optional[int] = None

        for slot in sorted(c_slots.keys()):
            _, dl, prb_str, rrc, drops, attempts, avail = c_slots[slot]
            if config.exclude_decommissioned and cmeta["status"] == "decommissioned":
                continue
            c_clean += 1
            if prev_dl is None:
                vol = 0 if config.first_reading_zero else dl
            elif dl >= prev_dl:
                vol = dl - prev_dl
            else:
                c_rest += 1
                vol = dl if config.restart_mode == "use_reading" else 0
            prev_dl = dl
            c_bytes += vol

            prb_val: Optional[float] = None
            if prb_str != "":
                prb_val = float(prb_str)
                if cmeta["vendor"] in ratio_vendors:
                    prb_val *= 100.0
                c_prb_s += prb_val
                c_prb_c += 1

            is_down = (avail < config.down_avail_threshold) if config.down_avail_operator == "<" else (avail <= config.down_avail_threshold)
            if is_down:
                if ds is not None and de == slot - 1:
                    de = slot
                else:
                    if ds is not None and de is not None:
                        if de - ds + 1 >= config.min_down_intervals:
                            cell_down_runs[cid].append((ds, de))
                        else:
                            single_down_count += 1
                    ds, de = slot, slot
            else:
                if ds is not None and de is not None:
                    if de - ds + 1 >= config.min_down_intervals:
                        cell_down_runs[cid].append((ds, de))
                    else:
                        single_down_count += 1
                    ds, de = None, None

            cell_series[cid][slot] = (vol, prb_val, rrc, avail, drops, attempts)

        if ds is not None and de is not None:
            if de - ds + 1 >= config.min_down_intervals:
                cell_down_runs[cid].append((ds, de))
            else:
                single_down_count += 1

        cell_traffic_bytes[cid] = c_bytes
        cell_restarts[cid] = c_rest
        cell_prb_sum[cid] = c_prb_s
        cell_prb_cnt[cid] = c_prb_c
        cell_clean_cnt[cid] = c_clean
        total_bytes += c_bytes
        total_restarts += c_rest
        prb_sum += c_prb_s
        prb_count += c_prb_c
        clean_readings += c_clean

    # Site-level incident merge & planned classification
    by_site_runs: Dict[str, List[Tuple[int, int, str]]] = defaultdict(list)
    for cid, runs in cell_down_runs.items():
        sid = cells[cid]["site_id"]
        for s, e in runs:
            by_site_runs[sid].append((s, e, cid))

    all_incidents: List[dict] = []
    planned_slots_by_cell: Dict[str, set] = defaultdict(set)
    unplanned_slots_by_cell: Dict[str, set] = defaultdict(set)

    for sid, runs in sorted(by_site_runs.items()):
        runs.sort()
        merged: List[Tuple[int, int, set]] = []
        if config.merge_site_incidents:
            cs, ce, cset = runs[0][0], runs[0][1], {runs[0][2]}
            for s, e, cid in runs[1:]:
                if s <= ce + config.site_merge_gap_intervals:
                    ce = max(ce, e)
                    cset.add(cid)
                else:
                    merged.append((cs, ce, cset))
                    cs, ce, cset = s, e, {cid}
            merged.append((cs, ce, cset))
        else:
            for s, e, cid in runs:
                merged.append((s, e, {cid}))

        site_windows = maint_by_site.get(sid, [])
        for s, e, cset in merged:
            inc_start_dt = T0_UTC + timedelta(seconds=s * INTERVAL_SECONDS)
            inc_end_dt = T0_UTC + timedelta(seconds=(e + 1) * INTERVAL_SECONDS)
            inc_start_ts = inc_start_dt.timestamp()
            inc_end_ts = inc_end_dt.timestamp()
            matched_ticket = None
            matched_activity = None
            for w in site_windows:
                ok = (inc_start_ts < w["end_ts"] and inc_end_ts > w["start_ts"]) if config.maintenance_match_mode == "any_overlap" else (inc_start_ts >= w["start_ts"] and inc_end_ts <= w["end_ts"])
                if ok:
                    matched_ticket = w["ticket"]
                    matched_activity = w["activity"]
                    break
            is_planned = matched_ticket is not None
            first_cell = cells[sorted(cset)[0]]
            all_incidents.append(
                {
                    "site_id": sid,
                    "cluster": first_cell["cluster"],
                    "vendor": first_cell["vendor"],
                    "cells": sorted(cset),
                    "start_slot": s,
                    "end_slot": e,
                    "intervals": e - s + 1,
                    "duration_minutes": (e - s + 1) * 5,
                    "start_utc": inc_start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "end_utc": inc_end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "start_ist": inc_start_dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M IST"),
                    "end_ist": inc_end_dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M IST"),
                    "planned": is_planned,
                    "ticket": matched_ticket,
                    "activity": matched_activity,
                }
            )
            for cid in cset:
                for ds_i, de_i in cell_down_runs[cid]:
                    if ds_i >= s and de_i <= e:
                        target = planned_slots_by_cell[cid] if is_planned else unplanned_slots_by_cell[cid]
                        for slot_i in range(ds_i, de_i + 1):
                            target.add(slot_i)

    all_incidents.sort(key=lambda x: (x["start_slot"], x["site_id"]))
    for idx, inc in enumerate(all_incidents, start=1):
        inc["incident_id"] = f"INC-{idx:03d}"

    planned_incidents = [i for i in all_incidents if i["planned"]]
    unplanned_incidents = [i for i in all_incidents if not i["planned"]]
    matched_tickets = {i["ticket"] for i in planned_incidents if i["ticket"]}
    maint_enriched = [
        {
            "ticket": w["ticket"],
            "site_id": w["site_id"],
            "activity": w["activity"],
            "start_ist": w["start_ist"],
            "end_ist": w["end_ist"],
            "start_utc": w["start_utc"],
            "end_utc": w["end_utc"],
            "work_occurred": w["ticket"] in matched_tickets,
        }
        for w in maint_windows
    ]

    # Sleeping cell detection
    all_sleeping: List[dict] = []
    sleeping_slots_by_cell: Dict[str, set] = defaultdict(set)
    for cid in sorted(cells.keys()):
        cmeta = cells[cid]
        series = cell_series[cid]
        best_len, best_start, best_end = 0, -1, -1
        cur_s: Optional[int] = None
        cur_len = 0
        for slot in range(DAY2_START_INDEX, TOTAL_INTERVALS):
            d2 = series.get(slot)
            d1 = series.get(slot - DAY2_START_INDEX)
            ok = (
                d2 is not None and d1 is not None
                and d2[3] >= config.sleep_min_avail_sec and d2[0] <= config.sleep_max_vol_bytes and d2[2] == 0
                and d1[0] >= config.sleep_min_day1_vol_bytes and d1[2] >= config.sleep_min_day1_rrc
            )
            if ok:
                if cur_s is None:
                    cur_s, cur_len = slot, 1
                else:
                    cur_len += 1
                if cur_len > best_len:
                    best_len, best_start, best_end = cur_len, cur_s, slot
            else:
                cur_s, cur_len = None, 0
        if best_len >= config.sleep_min_run_intervals:
            for sl in range(best_start, best_end + 1):
                sleeping_slots_by_cell[cid].add(sl)
            d1_win_bytes = sum(series[s - DAY2_START_INDEX][0] for s in range(best_start, best_end + 1))
            d2_win_bytes = sum(series[s][0] for s in range(best_start, best_end + 1))
            d1_win_rrc = sum(series[s - DAY2_START_INDEX][2] for s in range(best_start, best_end + 1)) / best_len
            d2_win_rrc = sum(series[s][2] for s in range(best_start, best_end + 1)) / best_len
            d1_prbs = [series[s - DAY2_START_INDEX][1] for s in range(best_start, best_end + 1) if series[s - DAY2_START_INDEX][1] is not None]
            d2_prbs = [series[s][1] for s in range(best_start, best_end + 1) if series[s][1] is not None]
            all_sleeping.append(
                {
                    "cell_id": cid, "site_id": cmeta["site_id"], "cluster": cmeta["cluster"],
                    "vendor": cmeta["vendor"], "band_mhz": cmeta["band_mhz"],
                    "start_slot": best_start, "end_slot": best_end, "intervals": best_len,
                    "duration_minutes": best_len * 5,
                    "start_utc": slot_to_utc_str(best_start), "end_utc": slot_to_utc_str(best_end + 1),
                    "start_ist": slot_to_ist_str(best_start), "end_ist": slot_to_ist_str(best_end + 1),
                    "day1_window_gb": round(d1_win_bytes / config.gb_divisor, 3),
                    "day2_window_gb": round(d2_win_bytes / config.gb_divisor, 3),
                    "day1_window_avg_rrc": round(d1_win_rrc, 1), "day2_window_avg_rrc": round(d2_win_rrc, 1),
                    "day1_window_avg_prb": round(sum(d1_prbs) / len(d1_prbs), 2) if d1_prbs else None,
                    "day2_window_avg_prb": round(sum(d2_prbs) / len(d2_prbs), 2) if d2_prbs else None,
                    "day1_total_gb": round(sum(series[s][0] for s in series if s < DAY2_START_INDEX) / config.gb_divisor, 2),
                    "day2_total_gb": round(sum(series[s][0] for s in series if s >= DAY2_START_INDEX) / config.gb_divisor, 2),
                    "day1_window_series_mb": [round(series[s - DAY2_START_INDEX][0] / 1_000_000.0, 2) for s in range(best_start, best_end + 1)],
                    "day2_window_series_mb": [round(series[s][0] / 1_000_000.0, 2) for s in range(best_start, best_end + 1)],
                }
            )

    all_sleeping.sort(key=lambda x: (-x["intervals"], x["cell_id"]))

    # Rebuild heatmap + cells_detail
    heatmap_rows: List[dict] = []
    cells_detail: Dict[str, dict] = {}
    for cid in sorted(cells.keys()):
        cmeta = cells[cid]
        series = cell_series[cid]
        dec_slot = cmeta["decommissioned_slot"]
        p_slots = planned_slots_by_cell.get(cid, set())
        u_slots = unplanned_slots_by_cell.get(cid, set())
        s_slots = sleeping_slots_by_cell.get(cid, set())
        chars, vol_mb_arr, prb_arr, rrc_arr, avail_arr = [], [], [], [], []
        for slot in range(TOTAL_INTERVALS):
            rec = series.get(slot)
            if rec is None:
                chars.append("D" if (dec_slot is not None and slot >= dec_slot) else "M")
                vol_mb_arr.append(None); prb_arr.append(None); rrc_arr.append(None); avail_arr.append(None)
            else:
                vol, prb_val, rrc, avail, _, _ = rec
                if slot in p_slots: chars.append("P")
                elif slot in u_slots or avail <= config.down_avail_threshold: chars.append("R")
                elif slot in s_slots: chars.append("S")
                else: chars.append("G")
                vol_mb_arr.append(round(vol / 1_000_000.0, 3))
                prb_arr.append(round(prb_val, 2) if prb_val is not None else None)
                rrc_arr.append(rrc); avail_arr.append(avail)
        heatmap_rows.append({
            "cell_id": cid, "site_id": cmeta["site_id"], "cluster": cmeta["cluster"],
            "vendor": cmeta["vendor"], "band_mhz": cmeta["band_mhz"], "status": cmeta["status"],
            "total_gb": round(cell_traffic_bytes[cid] / config.gb_divisor, 3),
            "mean_prb": round(cell_prb_sum[cid] / cell_prb_cnt[cid], 2) if cell_prb_cnt[cid] else None,
            "is_sleeping": cid in sleeping_slots_by_cell, "states": "".join(chars),
        })
        cells_detail[cid] = {
            **cmeta, "clean_readings": cell_clean_cnt[cid], "restarts": cell_restarts[cid],
            "total_gb": round(cell_traffic_bytes[cid] / config.gb_divisor, 3),
            "mean_prb": round(cell_prb_sum[cid] / cell_prb_cnt[cid], 2) if cell_prb_cnt[cid] else None,
            "vol_mb": vol_mb_arr, "prb_pct": prb_arr, "rrc_conn": rrc_arr, "avail_sec": avail_arr,
        }

    elapsed_sec = max(1e-6, time.perf_counter() - t_start)
    total_traffic_gb = round(total_bytes / config.gb_divisor, 2)
    mean_prb_pct = round(prb_sum / prb_count, 2) if prb_count else 0.0

    hourly_stats = []
    for h in range(48):
        s0, s1 = h * 12, (h + 1) * 12
        h_bytes = sum(cd["vol_mb"][sl] for cd in cells_detail.values() for sl in range(s0, s1) if cd["vol_mb"][sl] is not None)
        h_prbs = [cd["prb_pct"][sl] for cd in cells_detail.values() for sl in range(s0, s1) if cd["prb_pct"][sl] is not None]
        h_down = sum(1 for cd in cells_detail.values() for sl in range(s0, s1) if cd["avail_sec"][sl] is not None and cd["avail_sec"][sl] <= config.down_avail_threshold)
        hourly_stats.append({
            "hour_index": h, "label_utc": slot_to_utc_str(s0)[5:16].replace("T", " "),
            "traffic_gb": round(h_bytes / 1000.0, 2),
            "mean_prb_pct": round(sum(h_prbs) / len(h_prbs), 2) if h_prbs else 0.0,
            "down_cell_intervals": h_down,
        })

    summary = {
        "handover_ref": HANDOVER_REF,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "answers": {
            "A1_clean_readings": clean_readings,
            "A2_total_traffic_gb": total_traffic_gb,
            "A3_unplanned_incidents": len(unplanned_incidents),
            "A4_mean_prb_pct": mean_prb_pct,
            "A5_sleeping_cells": ",".join(sorted(s["cell_id"] for s in all_sleeping)),
            "A6_total_traffic_gb": total_traffic_gb,
            "A7_unplanned_incidents": len(unplanned_incidents),
        },
        "late_merge": {
            "late_file": str(late_path),
            "late_rows_read": late_rows_read,
            "filled_gaps": filled_gaps,
            "replaced_existing": replaced_existing,
            "ignored_lower_seq": ignored_lower_seq,
            "affected_cells": len(affected_cells),
        },
        "stats": {
            "raw_rows_streamed": clean_readings,
            "duplicates_dropped": ignored_lower_seq,
            "late_dropped": 0,
            "clean_readings": clean_readings,
            "total_traffic_bytes": total_bytes,
            "total_traffic_gb": total_traffic_gb,
            "counter_restarts": total_restarts,
            "mean_prb_pct": mean_prb_pct,
            "prb_samples": prb_count,
            "total_cells": len(cells),
            "active_cells": sum(1 for c in cells.values() if c["status"] == "active"),
            "decommissioned_cells": sum(1 for c in cells.values() if c["status"] != "active"),
            "total_sites": len({c["site_id"] for c in cells.values()}),
            "total_incidents": len(all_incidents),
            "planned_incidents": len(planned_incidents),
            "unplanned_incidents": len(unplanned_incidents),
            "single_down_intervals_ignored": single_down_count,
            "sleeping_cells_count": len(all_sleeping),
            "maintenance_windows_total": len(maint_windows),
            "maintenance_windows_with_outage": len(matched_tickets),
        },
        "dictionary_errata": {
            "column": "kpi_5min.prb_util",
            "documented": "ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1.",
            "observed_in_data": "ALPHA (0-99.5) and BRAVO (0-99.5) send a percentage; CHARLIE (0-0.995) sends a ratio from 0 to 1.",
            "action_taken": "Normalized CHARLIE prb_util by multiplying by 100.0 (configurable via ratio_vendors).",
        },
        "performance": {
            "workers": 1,
            "elapsed_seconds": round(elapsed_sec, 4),
            "rows_per_second": round(late_rows_read / elapsed_sec, 1),
        },
        "hourly_stats": hourly_stats,
        "config": config.to_dict(),
    }

    with (out_dir / "summary.json").open("w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    with (out_dir / "incidents.json").open("w", encoding="utf-8") as f:
        json.dump({"handover_ref": HANDOVER_REF, "incidents": all_incidents, "maintenance_windows": maint_enriched}, f, indent=2)
    with (out_dir / "sleeping_cells.json").open("w", encoding="utf-8") as f:
        json.dump({"handover_ref": HANDOVER_REF, "sleeping_cells": all_sleeping, "method": {"description": "Day-2 vs Day-1 same-time-of-day baseline", "criteria": f"min_run={config.sleep_min_run_intervals}"}}, f, indent=2)
    with (out_dir / "heatmap.json").open("w", encoding="utf-8") as f:
        json.dump({"handover_ref": HANDOVER_REF, "total_intervals": TOTAL_INTERVALS, "day2_start_index": DAY2_START_INDEX, "feed_start_utc": FEED_START_UTC, "rows": heatmap_rows}, f)
    with (out_dir / "cells_detail.json").open("w", encoding="utf-8") as f:
        json.dump({"handover_ref": HANDOVER_REF, "cells": cells_detail}, f)
    with state_path.open("w", encoding="utf-8") as f:
        json.dump({"handover_ref": HANDOVER_REF, "raw_slots": {cid: {str(sl): list(v) for sl, v in smap.items()} for cid, smap in raw_slots.items()}}, f)

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="NOC Night Shift Handover streaming pipeline")
    parser.add_argument("--data-dir", default="data", help="Directory containing kpi_5min.csv, cells.csv, maintenance.csv")
    parser.add_argument("--input", default=None, help="Optional path to replacement kpi_5min.csv file")
    parser.add_argument("--output-dir", default="output", help="Directory to write processed JSON artifacts")
    parser.add_argument("--config", default=None, help="Optional path to JSON config override")
    parser.add_argument("--workers", type=int, default=4, help="Number of worker processes")
    parser.add_argument("--benchmark", action="store_true", help="Benchmark 1 worker vs 4 workers")
    parser.add_argument("--merge-late", default=None, help="Merge late CSV into persisted output/state.json without re-reading kpi_5min.csv")
    args = parser.parse_args()

    cfg = PipelineConfig.load(args.config) if args.config else PipelineConfig()
    cfg.data_dir = args.data_dir
    cfg.kpi_file = args.input
    cfg.output_dir = args.output_dir
    cfg.workers = args.workers

    if args.merge_late:
        if args.config is None:
            cfg.min_down_intervals = 3
        summary = merge_late_file(Path(args.merge_late), cfg)
        print(json.dumps({"handover_ref": summary["handover_ref"], "late_merge": summary["late_merge"], "answers": summary["answers"], "performance": summary["performance"]}, indent=2))
    elif args.benchmark:
        bench = run_benchmark(cfg)
        print(json.dumps(bench, indent=2))
    else:
        summary = run_pipeline(cfg, save_outputs=True)
        print(json.dumps({"handover_ref": summary["handover_ref"], "answers": summary["answers"], "performance": summary["performance"]}, indent=2))


if __name__ == "__main__":
    main()
