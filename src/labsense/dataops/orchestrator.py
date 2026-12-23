from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Protocol


@dataclass(frozen=True)
class DataInterval:
    start: datetime
    end: datetime


class TransientPipelineError(RuntimeError):
    pass


class DataQualityPipelineError(ValueError):
    pass


class OrchestratorPort(Protocol):
    def run_once(self, interval: DataInterval) -> dict[str, object]: ...

    def serve(self, interval_seconds: int = 30) -> None: ...

    def backfill(self, intervals: list[DataInterval], dry_run: bool = False) -> list[dict[str, object]]: ...


class PrefectOrchestratorAdapter:
    def __init__(
        self,
        pipeline_fn: Callable[[DataInterval], dict[str, object]],
        failure_webhook_url: str = "http://localhost:8090/pipeline-alerts",
    ) -> None:
        self.pipeline_fn = pipeline_fn
        self.failure_webhook_url = failure_webhook_url

    def run_once(self, interval: DataInterval) -> dict[str, object]:
        return self.pipeline_fn(interval)

    def serve(self, interval_seconds: int = 30) -> None:
        _ = interval_seconds
        raise NotImplementedError

    def backfill(self, intervals: list[DataInterval], dry_run: bool = False) -> list[dict[str, object]]:
        _ = (intervals, dry_run)
        raise NotImplementedError
