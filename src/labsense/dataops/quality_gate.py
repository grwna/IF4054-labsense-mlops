from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Literal

RuleAction = Literal["lolos", "karantina", "buang"]


@dataclass(frozen=True)
class QualityReport:
    interval_start: datetime
    interval_end: datetime
    total_rows: int
    passed_rows: int
    quarantined_rows: int
    dropped_rows: int
    rule_counts: dict[str, int]
    clean_uri: str
    quarantine_uri: str


def run_quality_gate(
    raw_dir: Path,
    curated_dir: Path,
    quarantine_dir: Path,
    interval_start: datetime,
    interval_end: datetime,
) -> QualityReport:
    _ = (raw_dir, curated_dir, quarantine_dir, interval_start, interval_end)
    raise NotImplementedError
