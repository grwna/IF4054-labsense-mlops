from datetime import datetime
from pathlib import Path
from typing import Protocol, Sequence
import pandas as pd


class FeatureStorePort(Protocol):
    def apply_definitions(self) -> None: ...

    def write_offline_features(
        self,
        interval_start: datetime,
        interval_end: datetime,
        features_df: pd.DataFrame,
    ) -> Path: ...

    def materialize_online(
        self,
        interval_start: datetime,
        interval_end: datetime,
    ) -> None: ...

    def get_historical_features(
        self,
        entity_df: pd.DataFrame,
        feature_names: Sequence[str],
    ) -> pd.DataFrame: ...

    def get_online_features(
        self,
        mote_ids: Sequence[int],
        feature_names: Sequence[str],
    ) -> pd.DataFrame: ...


class FeastFeatureStoreAdapter:
    def __init__(self, repo_path: Path) -> None:
        self.repo_path = repo_path

    def apply_definitions(self) -> None:
        raise NotImplementedError

    def write_offline_features(
        self,
        interval_start: datetime,
        interval_end: datetime,
        features_df: pd.DataFrame,
    ) -> Path:
        _ = (interval_start, interval_end, features_df)
        raise NotImplementedError

    def materialize_online(
        self,
        interval_start: datetime,
        interval_end: datetime,
    ) -> None:
        _ = (interval_start, interval_end)
        raise NotImplementedError

    def get_historical_features(
        self,
        entity_df: pd.DataFrame,
        feature_names: Sequence[str],
    ) -> pd.DataFrame:
        _ = (entity_df, feature_names)
        raise NotImplementedError

    def get_online_features(
        self,
        mote_ids: Sequence[int],
        feature_names: Sequence[str],
    ) -> pd.DataFrame:
        _ = (mote_ids, feature_names)
        raise NotImplementedError
