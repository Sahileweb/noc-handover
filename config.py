"""Configuration for the Night Shift Handover streaming KPI pipeline."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import List


HANDOVER_REF = "NOC-7775"
FEED_START_UTC = "2026-12-07T00:00:00Z"
INTERVAL_SECONDS = 300
TOTAL_INTERVALS = 576
DAY2_START_INDEX = 288


@dataclass
class PipelineConfig:
    """All rule parameters externalized so Change Requests do not require rewrites."""

    data_dir: str = "data"
    kpi_file: str | None = None
    output_dir: str = "output"
    workers: int = 4
    batch_size: int = 1000
    queue_maxsize: int = 16

    # R1 & R2: Deduplication & event-time watermark
    duplicate_rule: str = "highest_seq"  # "highest_seq" | "lowest_seq" | "latest_arrival_wins"
    watermark_minutes: int = 120
    drop_beyond_watermark: bool = False

    # R3: Traffic counter & GB conversion
    gb_divisor: float = 1_000_000_000.0
    first_reading_zero: bool = True
    restart_mode: str = "use_reading"  # "use_reading" | "zero"
    exclude_decommissioned: bool = False

    # R4, R5, R6: Availability, incidents, maintenance windows
    down_avail_operator: str = "<="  # "<=" | "<"
    down_avail_threshold: int = 0
    min_down_intervals: int = 2
    merge_site_incidents: bool = True
    site_merge_gap_intervals: int = 0  # 0 = overlapping in time; 1 = adjacent also merged
    maintenance_match_mode: str = "fully_inside"  # "fully_inside" | "any_overlap"

    # R7: PRB normalization (data dictionary said BRAVO, actual data is CHARLIE)
    ratio_vendors: List[str] = field(default_factory=lambda: ["CHARLIE"])

    # Sleeping cell detection (Day 2 vs Day 1 same-time-of-day baseline)
    sleep_min_run_intervals: int = 12  # 12 * 5m = 60 min contiguous silence
    sleep_min_day1_vol_bytes: int = 1  # Day-1 counterpart slot must have > 0 traffic
    sleep_min_day1_rrc: int = 1        # Day-1 counterpart slot must have > 0 RRC users
    sleep_max_vol_bytes: int = 0       # Day-2 traffic threshold to count as silent
    sleep_min_avail_sec: int = 1       # Cell must report itself available (> 0)

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict) -> "PipelineConfig":
        valid = {k: v for k, v in raw.items() if k in cls.__dataclass_fields__}
        return cls(**valid)

    @classmethod
    def load(cls, path: str | Path) -> "PipelineConfig":
        p = Path(path)
        if not p.exists():
            return cls()
        with p.open("r", encoding="utf-8") as f:
            return cls.from_dict(json.load(f))

    def save(self, path: str | Path) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("w", encoding="utf-8") as f:
            json.dump(self.to_dict(), f, indent=2)
