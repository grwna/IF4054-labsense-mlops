from dataclasses import dataclass
import pandas as pd


@dataclass(frozen=True)
class DriftResult:
    drift_detected: bool
    psi_by_feature: dict[str, float]
    ks_pvalue_by_feature: dict[str, float]
    drifted_features: list[str]
    quality_guard_passed: bool


def evaluate_drift(
    reference_df: pd.DataFrame,
    current_df: pd.DataFrame,
    psi_threshold: float = 0.20,
    ks_alpha: float = 0.05,
    quality_pass_ratio: float = 1.0,
) -> DriftResult:
    _ = (reference_df, current_df, psi_threshold, ks_alpha, quality_pass_ratio)
    raise NotImplementedError
