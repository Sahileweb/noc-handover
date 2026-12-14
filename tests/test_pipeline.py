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


if __name__ == "__main__":
    unittest.main()
