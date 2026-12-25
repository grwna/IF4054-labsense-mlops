from typing import Literal
from pydantic import BaseModel, ConfigDict, Field
from labsense.contracts.data_contract import UtcDatetime

FaultType = Literal[
    "none",
    "offset",
    "spike",
    "slow_drift",
    "global_noise",
    "global_drift",
    "dropout",
    "corrupt",
    "duplicate",
    "late_shuffle",
    "volume_spike",
]


class ChaosScenario(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    scenario_id: str = "baseline"
    fault_type: FaultType = "none"
    target_motes: list[int] = Field(default_factory=list)
    magnitude: float = 0.0
    start_event_time: UtcDatetime | None = None
    duration_minutes: int = Field(default=0, ge=0)
    seed: int = 42


class TruthLogEntry(BaseModel):
    scenario_id: str
    fault_type: FaultType
    moteid: int | None = None
    event_id: str | None = None
    event_time: UtcDatetime | None = None
    send_time: UtcDatetime
    original_value: dict[str, object] = Field(default_factory=dict)
    mutated_value: dict[str, object] = Field(default_factory=dict)
    action: str
    seed: int
