"""Unit and integration tests for pipeline rules R1-R7, sleeping cells, and API contract."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from app import app
from config import HANDOVER_REF, PipelineConfig
from pipeline import run_pipeline


class PipelineRulesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.data_dir = self.root / "data"
        self.out_dir = self.root / "output"
        self.data_dir.mkdir()

        # 2 sites, 4 cells across ALPHA, BRAVO, CHARLIE
        (self.data_dir / "cells.csv").write_text(
            "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
            "S1-1,S1,CL-01,ALPHA,700,active,\n"
            "S1-2,S1,CL-01,BRAVO,1800,active,\n"
            "S2-1,S2,CL-02,CHARLIE,2300,active,\n"
            "S2-2,S2,CL-02,CHARLIE,700,active,\n",
            encoding="utf-8",
        )
        # Maintenance window on S1: 2026-12-07 06:00..06:30 IST = 2026-12-07 00:30..01:00 UTC (slots 6..11)
        (self.data_dir / "maintenance.csv").write_text(
            "ticket,site_id,activity,start_ist,end_ist\n"
            "CHG-100,S1,Power audit,2026-12-07 06:00,2026-12-07 06:30\n",
            encoding="utf-8",
        )

        # Build synthetic KPI stream covering R1..R7 + sleeping cell on S2-2 (Day 2 slots 300..315)
        rows = []
        seq = 1
        from datetime import datetime, timedelta, timezone

        t0 = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)

        def add_row(slot: int, cid: str, dl: int, prb: str, rrc: int, avail: int, custom_seq: int | None = None):
            nonlocal seq
            s = seq if custom_seq is None else custom_seq
            if custom_seq is None:
                seq += 1
            ts = (t0 + timedelta(minutes=5 * slot)).strftime("%Y-%m-%dT%H:%M:%SZ")
            rows.append(f"{s},{ts},{cid},{dl},{prb},{rrc},0,{rrc*2},{avail}")

        # S1-1: counter 1000, 1500, 300 (restart!), 700; down at slots 6,7 (inside maint -> planned) & slot 20 (single -> ignored)
        dl = 1000
        for slot in range(0, 24):
            if slot == 1:
                dl = 1500
            elif slot == 2:
                dl = 300  # restart -> vol=300
            elif slot > 2:
                dl += 400
            avail = 0 if slot in (6, 7, 20) else 300
            add_row(slot, "S1-1", dl, "50.0" if slot != 5 else "", 10, avail)

        # Duplicate for S1-1 at slot 1 with HIGHER ingest_seq and dl=1700 (should win: slot1=700, slot2=300, slot3=1900-300=1600)
        add_row(1, "S1-1", 1700, "60.0", 12, 300, custom_seq=999999)

        # S1-2 (BRAVO, percentage!): overlapping down at slots 7,8 -> merges with S1-1 slots 6,7 => S1 planned incident 6..8 (inside 6..11)
        for slot in range(0, 24):
            avail = 0 if slot in (7, 8) else 300
            add_row(slot, "S1-2", 1000 + slot * 100, "20.0", 5, avail)

        # S2-1 (CHARLIE, ratio 0..1!): down at slots 10,11 -> unplanned incident!
        for slot in range(0, 24):
            avail = 0 if slot in (10, 11) else 300
            add_row(slot, "S2-1", 1000 + slot * 200, "0.40", 8, avail)

        # S2-2 (CHARLIE): active on Day 1 (slots 10..29), sleeping on Day 2 (slots 298..317)
        c_dl = 1000
        for slot in range(0, 40):
            if slot > 0:
                c_dl += 5000
            add_row(slot, "S2-2", c_dl, "0.50", 25, 300)
        for slot in range(288, 325):
            if 298 <= slot <= 317:
                # Sleeping: available=300, frozen dl, rrc=0
                add_row(slot, "S2-2", c_dl, "0.02", 0, 300)
            else:
                c_dl += 5000
                add_row(slot, "S2-2", c_dl, "0.50", 25, 300)

        with (self.data_dir / "kpi_5min.csv").open("w", encoding="utf-8", newline="") as f:
            f.write("ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n")
            f.write("\n".join(rows) + "\n")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_rules_and_worker_determinism(self) -> None:
        cfg1 = PipelineConfig(data_dir=str(self.data_dir), output_dir=str(self.out_dir), workers=1)
        cfg4 = PipelineConfig(data_dir=str(self.data_dir), output_dir=str(self.out_dir), workers=4)

        res1 = run_pipeline(cfg1, save_outputs=False)
        res4 = run_pipeline(cfg4, save_outputs=True)

        self.assertEqual(res1["answers"], res4["answers"])
        self.assertEqual(res4["handover_ref"], HANDOVER_REF)
        # Clean readings: 24 + 24 + 24 + 40 + 37 = 149 (1 duplicate dropped)
        self.assertEqual(res4["answers"]["A1_clean_readings"], 149)
        self.assertEqual(res4["stats"]["duplicates_dropped"], 1)
        # 1 planned (S1 slots 6..8 inside 6..11), 1 unplanned (S2 slots 10..11)
        self.assertEqual(res4["stats"]["planned_incidents"], 1)
        self.assertEqual(res4["answers"]["A3_unplanned_incidents"], 1)
        # Sleeping cell detected: S2-2
        self.assertEqual(res4["answers"]["A5_sleeping_cells"], "S2-2")
        # CHARLIE ratio normalized to 40% / 50% (not 0.4 / 0.5)
        self.assertGreater(res4["answers"]["A4_mean_prb_pct"], 25.0)

    def test_api_handover_ref_contract(self) -> None:
        cfg = PipelineConfig(data_dir=str(self.data_dir), output_dir=str(self.out_dir), workers=2)
        run_pipeline(cfg, save_outputs=True)

        import app as app_mod

        orig_data, orig_out = app_mod.DATA_DIR, app_mod.OUTPUT_DIR
        app_mod.DATA_DIR = self.data_dir
        app_mod.OUTPUT_DIR = self.out_dir
        app_mod._clear_cache()
        try:
            client = app.test_client()
            for ep in ["/api/health", "/api/summary", "/api/incidents", "/api/sleeping-cells", "/api/heatmap", "/api/cell/S2-2"]:
                r = client.get(ep)
                self.assertEqual(r.status_code, 200, f"Failed GET {ep}: {r.data}")
                body = json.loads(r.get_data(as_text=True))
                self.assertIsInstance(body, dict)
                self.assertEqual(body.get("handover_ref"), HANDOVER_REF, f"Missing handover_ref on {ep}")

            # Also verify 404 JSON includes handover_ref
            r404 = client.get("/api/cell/NON_EXISTENT")
            self.assertEqual(r404.status_code, 404)
            self.assertEqual(json.loads(r404.get_data(as_text=True)).get("handover_ref"), HANDOVER_REF)
        finally:
            app_mod.DATA_DIR = orig_data
            app_mod.OUTPUT_DIR = orig_out
            app_mod._clear_cache()

    def test_r3_and_watermark_properties(self) -> None:
        """Verify R3 (a-f) explicitly: ts-order diff, missing gap diff, first=0, restart=reading, dup replace, 2h watermark."""
        from datetime import datetime, timedelta, timezone

        r3_data = self.root / "r3_data"
        r3_out = self.root / "r3_out"
        r3_data.mkdir()

        (r3_data / "cells.csv").write_text(
            "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
            "C1-1,C1,CL-01,ALPHA,700,active,\n",
            encoding="utf-8",
        )
        (r3_data / "maintenance.csv").write_text(
            "ticket,site_id,activity,start_ist,end_ist\n",
            encoding="utf-8",
        )

        t0 = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)

        def row(seq: int, slot: int, dl: int) -> str:
            ts = (t0 + timedelta(minutes=5 * slot)).strftime("%Y-%m-%dT%H:%M:%SZ")
            return f"{seq},{ts},C1-1,{dl},10.0,1,0,2,300"

        # (c) First reading slot 0: dl=1000 -> vol=0
        # (b) Slot 1 is MISSING!
        # (a) Slot 2 arrives AFTER slot 3 (out-of-order): slot 2 dl=1600 -> diff to slot 0 = 600
        # (e) Duplicate at slot 2 with higher ingest_seq=999 arriving later: dl=1800 -> replaces 1600, so slot 2 vol=800
        #     Slot 3: dl=2500 -> diff to slot 2 (1800) = 700
        # (d) Slot 4 restart: dl=300 (< 2500) -> vol=300
        # (f) Slot 26 arrives (max_slot=26 -> watermark=2, so slot 2 is STILL inside [2..26] window when slot 25 arrives,
        #     and a 23-slot-late duplicate at slot 3 arriving when max_slot=26 is STILL accepted!)
        lines = [
            row(1, 0, 1000),
            row(2, 3, 2500),
            row(3, 2, 1600),       # out-of-order (ts < slot 3)
            row(4, 4, 300),        # restart
            row(5, 26, 5000),      # advances global_max_slot to 26 (watermark = 26 - 24 = 2)
            row(999, 2, 1800),     # duplicate at slot 2 (== watermark) with higher seq -> must still replace!
            row(1000, 3, 2600),    # 23-slot late duplicate at slot 3 -> must still replace!
        ]
        # Total expected volume:
        # slot 0: 0
        # slot 2: 1800 - 1000 = 800
        # slot 3: 2600 - 1800 = 800
        # slot 4: 300 (restart)
        # slot 26: 5000 - 300 = 4700
        # Total = 6600 bytes
        (r3_data / "kpi_5min.csv").write_text(
            "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
            + "\n".join(lines)
            + "\n",
            encoding="utf-8",
        )

        cfg = PipelineConfig(data_dir=str(r3_data), output_dir=str(r3_out), workers=1, batch_size=2)
        res = run_pipeline(cfg, save_outputs=False)
        self.assertEqual(res["answers"]["A1_clean_readings"], 5)
        self.assertEqual(res["stats"]["total_traffic_bytes"], 6600)
        self.assertEqual(res["stats"]["counter_restarts"], 1)
        self.assertEqual(res["stats"]["late_dropped"], 0)

    def test_incident_merging_and_window_boundaries(self) -> None:
        """Verify adjacent runs stay separate, edge-touching is planned, and 1-slot overhang flips under fully_inside vs any_overlap."""
        from datetime import datetime, timedelta, timezone

        b_data = self.root / "b_data"
        b_out = self.root / "b_out"
        b_data.mkdir()

        (b_data / "cells.csv").write_text(
            "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
            "B1-1,B1,CL-01,ALPHA,700,active,\n"
            "B1-2,B1,CL-01,ALPHA,1800,active,\n",
            encoding="utf-8",
        )
        # Window: 2026-12-07 06:00..06:30 IST = 00:30..01:00 UTC (slots 6..11)
        (b_data / "maintenance.csv").write_text(
            "ticket,site_id,activity,start_ist,end_ist\n"
            "CHG-EDGE,B1,Test work,2026-12-07 06:00,2026-12-07 06:30\n",
            encoding="utf-8",
        )

        t0 = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
        rows = []
        seq = 1
        # B1-1 down at slots 6,7 (touches start edge 6) and adjacent non-overlapping B1-2 down at slots 8,9
        # Plus B1-1 down at slots 10,11,12 (extends 1 slot past end edge 11!)
        for slot in range(0, 16):
            ts = (t0 + timedelta(minutes=5 * slot)).strftime("%Y-%m-%dT%H:%M:%SZ")
            av1 = 0 if slot in (6, 7, 10, 11, 12) else 300
            av2 = 0 if slot in (8, 9) else 300
            rows.append(f"{seq},{ts},B1-1,{1000+slot*10},10.0,1,0,2,{av1}")
            seq += 1
            rows.append(f"{seq},{ts},B1-2,{1000+slot*10},10.0,1,0,2,{av2}")
            seq += 1

        (b_data / "kpi_5min.csv").write_text(
            "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
            + "\n".join(rows)
            + "\n",
            encoding="utf-8",
        )

        # Adjacent runs (6..7, 8..9, 10..12) stay 3 separate incidents when site_merge_gap_intervals=0
        cfg_strict = PipelineConfig(data_dir=str(b_data), output_dir=str(b_out), workers=1, maintenance_match_mode="fully_inside")
        res_strict = run_pipeline(cfg_strict, save_outputs=False)
        self.assertEqual(res_strict["stats"]["total_incidents"], 3)
        self.assertEqual(res_strict["stats"]["planned_incidents"], 2)   # 6..7 and 8..9
        self.assertEqual(res_strict["answers"]["A3_unplanned_incidents"], 1)  # 10..12 extends 1 slot past 11

        # Under any_overlap, 10..12 also becomes planned
        cfg_overlap = PipelineConfig(data_dir=str(b_data), output_dir=str(b_out), workers=1, maintenance_match_mode="any_overlap")
        res_overlap = run_pipeline(cfg_overlap, save_outputs=False)
        self.assertEqual(res_overlap["stats"]["planned_incidents"], 3)
        self.assertEqual(res_overlap["answers"]["A3_unplanned_incidents"], 0)

    def test_exact_24_slot_late_boundary_and_down_operator(self) -> None:
        """Verify exact 24-slot-late row in a later batch is accepted (watermark_slots + 1) and down_avail_operator works."""
        from datetime import datetime, timedelta, timezone

        w_data = self.root / "w_data"
        w_out = self.root / "w_out"
        w_data.mkdir()

        (w_data / "cells.csv").write_text(
            "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
            "W1-1,W1,CL-01,ALPHA,700,active,\n",
            encoding="utf-8",
        )
        (w_data / "maintenance.csv").write_text(
            "ticket,site_id,activity,start_ist,end_ist\n",
            encoding="utf-8",
        )

        t0 = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)

        def mk(seq: int, slot: int, dl: int, avail: int = 300) -> str:
            ts = (t0 + timedelta(minutes=5 * slot)).strftime("%Y-%m-%dT%H:%M:%SZ")
            return f"{seq},{ts},W1-1,{dl},10.0,1,0,2,{avail}"

        # Batch 1 (batch_size=2): slot 0 and slot 26 -> global_max_slot=26
        # Batch 2: slot 2 (exactly 24 slots behind 26!) and slot 3 with avail=1
        lines = [
            mk(1, 0, 1000, 300),
            mk(2, 26, 5000, 300),
            mk(3, 2, 1500, 0),    # exactly 24 slots late!
            mk(4, 3, 2000, 0),    # down
        ]
        (w_data / "kpi_5min.csv").write_text(
            "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
            + "\n".join(lines)
            + "\n",
            encoding="utf-8",
        )

        cfg = PipelineConfig(
            data_dir=str(w_data),
            output_dir=str(w_out),
            workers=1,
            batch_size=2,
            down_avail_operator="<",
            down_avail_threshold=1,
        )
        res = run_pipeline(cfg, save_outputs=False)
        self.assertEqual(res["stats"]["late_dropped"], 0)
        self.assertEqual(res["answers"]["A1_clean_readings"], 4)
        self.assertEqual(res["answers"]["A3_unplanned_incidents"], 1)

    def test_merge_late_and_min_down_3(self) -> None:
        """Verify --merge-late: gap fill, higher-seq replace, lower-seq ignore, and 2-slot down ignored under min_down=3."""
        from datetime import datetime, timedelta, timezone
        from pipeline import merge_late_file

        m_data = self.root / "m_data"
        m_out = self.root / "m_out"
        m_data.mkdir()

        (m_data / "cells.csv").write_text(
            "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
            "M1-1,M1,CL-01,ALPHA,700,active,\n",
            encoding="utf-8",
        )
        (m_data / "maintenance.csv").write_text(
            "ticket,site_id,activity,start_ist,end_ist\n",
            encoding="utf-8",
        )

        t0 = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)

        def mk(seq: int, slot: int, dl: int, avail: int = 300) -> str:
            ts = (t0 + timedelta(minutes=5 * slot)).strftime("%Y-%m-%dT%H:%M:%SZ")
            return f"{seq},{ts},M1-1,{dl},10.0,1,0,2,{avail}"

        # Initial feed: slot 0 (dl=1000), slot 2 (dl=2000, gap at slot 1), slot 3 (dl=2500, avail=0), slot 4 (dl=2500, avail=0)
        (m_data / "kpi_5min.csv").write_text(
            "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
            + "\n".join([mk(10, 0, 1000), mk(11, 2, 2000), mk(12, 3, 2500, 0), mk(13, 4, 2500, 0)])
            + "\n",
            encoding="utf-8",
        )
        cfg = PipelineConfig(data_dir=str(m_data), output_dir=str(m_out), workers=1)
        base = run_pipeline(cfg, save_outputs=True)
        self.assertEqual(base["answers"]["A3_unplanned_incidents"], 1)  # 2 down slots (3,4) is an incident under min_down=2

        # Late file:
        # - slot 1 (seq=99, dl=1600): fills gap -> slot 1 vol=600, slot 2 vol=400 (changed from 1000!)
        # - slot 2 (seq=100, dl=2200): replaces seq=11 -> slot 2 vol=600, slot 3 vol=300
        # - slot 0 (seq=5, dl=9999): lower ingest_seq -> ignored!
        late_csv = m_data / "kpi_late.csv"
        late_csv.write_text(
            "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"
            + "\n".join([mk(99, 1, 1600), mk(100, 2, 2200), mk(5, 0, 9999)])
            + "\n",
            encoding="utf-8",
        )

        cfg_cr = PipelineConfig(data_dir=str(m_data), output_dir=str(m_out), workers=1, min_down_intervals=3)
        res = merge_late_file(late_csv, cfg_cr)
        self.assertEqual(res["late_merge"]["late_rows_read"], 3)
        self.assertEqual(res["late_merge"]["filled_gaps"], 1)
        self.assertEqual(res["late_merge"]["replaced_existing"], 1)
        self.assertEqual(res["late_merge"]["ignored_lower_seq"], 1)
        self.assertEqual(res["answers"]["A1_clean_readings"], 5)
        self.assertEqual(res["stats"]["total_traffic_bytes"], 1500)  # 0 + 600 + 600 + 300 + 0
        self.assertEqual(res["answers"]["A7_unplanned_incidents"], 0)  # 2-slot down run (3,4) ignored under min_down=3


if __name__ == "__main__":
    unittest.main()
