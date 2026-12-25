from datetime import datetime
from pydantic import BaseModel, ConfigDict, Field, field_validator
from labsense.contracts.data_contract import UtcDatetime

WINDOW_MINUTES = 5
NEIGHBOR_RADIUS_METERS = 10.0
FALLBACK_NEIGHBOR_K = 3


def validate_window_start(value: datetime) -> datetime:
    if value.minute % WINDOW_MINUTES != 0 or value.second != 0 or value.microsecond != 0:
        raise ValueError(f"window_start must align to a {WINDOW_MINUTES}-minute boundary with zero seconds")
    return value


FEATURE_COLUMNS: tuple[str, ...] = (
    "temp_mean_5m",
    "temp_std_5m",
    "temp_diff_nb",
    "temp_diff_nb_roll3",
    "temp_slope_15m",
    "temp_step_5m",
    "hum_diff_nb",
    "volt_mean_5m",
    "nb_active_count",
    "x",
    "y",
)

MODEL_FEATURE_COLUMNS: tuple[str, ...] = (
    "temp_diff_nb",
    "temp_diff_nb_roll3",
    "temp_slope_15m",
    "temp_step_5m",
    "temp_std_5m",
    "hum_diff_nb",
    "nb_active_count",
)

DRIFT_MONITOR_COLUMNS: tuple[str, ...] = (
    "temp_mean_5m",
    "volt_mean_5m",
    "hum_diff_nb",
    "temp_diff_nb",
)


class FeatureWindowRow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    moteid: int = Field(ge=1, le=54)
    window_start: UtcDatetime
    temp_mean_5m: float
    temp_std_5m: float = Field(ge=0.0)
    temp_diff_nb: float
    temp_diff_nb_roll3: float
    temp_slope_15m: float
    temp_step_5m: float
    hum_diff_nb: float
    volt_mean_5m: float
    nb_active_count: int = Field(ge=0)
    x: float
    y: float

    @field_validator("window_start")
    @classmethod
    def check_window_boundary(cls, value: datetime) -> datetime:
        return validate_window_start(value)
