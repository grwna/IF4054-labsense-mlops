from dataclasses import dataclass
from pathlib import Path
import pandas as pd


@dataclass(frozen=True)
class GateDecision:
    promoted: bool
    challenger_version: str
    challenger_f1: float
    champion_f1: float
    reason: str


def run_retrain_and_gate(
    recent_clean_features_df: pd.DataFrame,
    canary_features_df: pd.DataFrame,
    canary_labels: pd.Series,
    data_source_path: Path,
    min_f1: float = 0.80,
) -> GateDecision:
    _ = (recent_clean_features_df, canary_features_df, canary_labels, data_source_path, min_f1)
    raise NotImplementedError
