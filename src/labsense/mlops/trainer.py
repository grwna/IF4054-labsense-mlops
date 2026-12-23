from dataclasses import dataclass
from pathlib import Path
import pandas as pd


@dataclass(frozen=True)
class TrainingResult:
    run_id: str
    model_version: str
    data_version: str
    threshold: float
    canary_f1: float
    canary_c05_fpr: float


def train_and_track(
    train_features_df: pd.DataFrame,
    canary_features_df: pd.DataFrame,
    canary_labels: pd.Series,
    data_source_path: Path,
    tracking_uri: str = "http://localhost:5000",
    model_name: str = "labsense-fault-detector",
) -> TrainingResult:
    _ = (train_features_df, canary_features_df, canary_labels, data_source_path, tracking_uri, model_name)
    raise NotImplementedError
