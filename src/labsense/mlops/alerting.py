from datetime import datetime
from labsense.contracts import FaultAlertPayload, PredictResponse, SensorLocation


class EventTimeAlertEngine:
    def __init__(
        self,
        consecutive_windows: int = 2,
        severe_score_threshold: float = 0.92,
        cooldown_minutes: int = 30,
    ) -> None:
        self.consecutive_windows = consecutive_windows
        self.severe_score_threshold = severe_score_threshold
        self.cooldown_minutes = cooldown_minutes
        self._streaks: dict[int, int] = {}
        self._last_alert_event_time: dict[int, datetime] = {}

    def evaluate(
        self,
        prediction: PredictResponse,
        location: SensorLocation,
    ) -> FaultAlertPayload | None:
        _ = (prediction, location)
        raise NotImplementedError
