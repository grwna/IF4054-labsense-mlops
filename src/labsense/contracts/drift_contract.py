from pydantic import BaseModel, ConfigDict, Field
from labsense.contracts.data_contract import UtcDatetime
from labsense.contracts.feature_schema import DRIFT_MONITOR_COLUMNS, MODEL_FEATURE_COLUMNS


class DriftDistribution(BaseModel):
    model_config = ConfigDict(extra="allow")

    mean: float | None = None
    std: float | None = Field(default=None, ge=0.0)
    min_val: float | None = None
    max_val: float | None = None
    quantiles: dict[str, float] = Field(default_factory=dict)
    bin_edges: list[float] = Field(default_factory=list)
    bin_proportions: list[float] = Field(default_factory=list)
    sample_count: int | None = Field(default=None, ge=0)


class DriftReferenceManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: int = Field(default=1, ge=1)
    model_name: str = Field(default="labsense-fault-detector", min_length=1)
    model_version: str = Field(min_length=1)
    created_at: UtcDatetime
    feature_columns: list[str] = Field(default_factory=lambda: list(MODEL_FEATURE_COLUMNS))
    monitor_columns: list[str] = Field(default_factory=lambda: list(DRIFT_MONITOR_COLUMNS))
    reference_uri: str | None = None
    distributions: dict[str, DriftDistribution] = Field(default_factory=dict)
