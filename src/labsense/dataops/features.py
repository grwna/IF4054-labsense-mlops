from pathlib import Path
import pandas as pd
from labsense.contracts import FALLBACK_NEIGHBOR_K, NEIGHBOR_RADIUS_METERS, WINDOW_MINUTES


def compute_window_features(
    clean_df: pd.DataFrame,
    mote_locs_path: Path,
    window_minutes: int = WINDOW_MINUTES,
    neighbor_radius_m: float = NEIGHBOR_RADIUS_METERS,
    fallback_k: int = FALLBACK_NEIGHBOR_K,
) -> pd.DataFrame:
    _ = (clean_df, mote_locs_path, window_minutes, neighbor_radius_m, fallback_k)
    raise NotImplementedError
