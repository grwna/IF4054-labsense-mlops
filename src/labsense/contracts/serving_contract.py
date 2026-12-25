from datetime import datetime
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator
from labsense.contracts.data_contract import UtcDatetime
from labsense.contracts.feature_schema import validate_window_start


class SensorLocation(BaseModel):
    x: float
    y: float


class DeviatingFeature(BaseModel):
    feature: str
    value: float
    baseline_mean: float


class PredictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    moteid: int = Field(ge=1, le=54)
    window_start: UtcDatetime
    features: dict[str, float] | None = None

    @field_validator("window_start")
    @classmethod
    def check_window_boundary(cls, value: datetime) -> datetime:
        return validate_window_start(value)


class PredictResponse(BaseModel):
    moteid: int = Field(ge=1, le=54)
    window_start: UtcDatetime
    fault_score: float = Field(ge=0.0, le=1.0)
    is_fault: bool
    deviating_features: list[DeviatingFeature] = Field(default_factory=list)
    model_version: str

    @field_validator("window_start")
    @classmethod
    def check_window_boundary(cls, value: datetime) -> datetime:
        return validate_window_start(value)


class PredictBatchRequest(BaseModel):
    items: list[PredictRequest] = Field(min_length=1)


class PredictBatchResponse(BaseModel):
    predictions: list[PredictResponse]


class FaultAlertPayload(BaseModel):
    alert_id: str
    alert_type: Literal["possible_sensor_fault"] = "possible_sensor_fault"
    moteid: int = Field(ge=1, le=54)
    lokasi: SensorLocation
    waktu: UtcDatetime
    fitur_menyimpang: list[DeviatingFeature]
    fault_score: float = Field(ge=0.0, le=1.0)
    model_version: str
    consecutive_windows: int = Field(ge=1)


class PipelineAlertPayload(BaseModel):
    alert_id: str
    alert_type: Literal["pipeline_failure"] = "pipeline_failure"
    flow_name: str
    task_name: str
    run_id: str
    interval_start: UtcDatetime
    interval_end: UtcDatetime
    error_type: str
    message: str
    occurred_at: UtcDatetime
