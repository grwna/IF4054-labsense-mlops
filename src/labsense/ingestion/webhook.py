import argparse
from collections.abc import AsyncGenerator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
import logging
import math
import os
from pathlib import Path
import threading
from typing import Generic, TypeVar
from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from prometheus_client.metrics_core import Metric
from prometheus_client.registry import Collector
from pydantic import BaseModel, ValidationError
import uvicorn
from labsense.contracts import FaultAlertPayload, PipelineAlertPayload

logger = logging.getLogger(__name__)

ALERTS_FILENAME = "alerts.jsonl"
PIPELINE_ALERTS_FILENAME = "pipeline_alerts.jsonl"
RECENT_ALERT_METRIC_LIMIT = 20

AlertModelT = TypeVar("AlertModelT", bound=BaseModel)

__all__ = ["WebhookConfig", "app", "create_app", "main"]


@dataclass(frozen=True)
class WebhookConfig:
    runs_dir: Path = Path("runs")


class _JsonlAlertStore(Generic[AlertModelT]):
    def __init__(
        self,
        path: Path,
        model: type[AlertModelT],
        is_valid: Callable[[AlertModelT], bool] | None = None,
    ) -> None:
        self._path = path
        self._model = model
        self._is_valid = is_valid
        self._lock = threading.Lock()
        self._records = self._load()

    def _load(self) -> list[AlertModelT]:
        if not self._path.exists():
            return []
        loaded: list[AlertModelT] = []
        with self._path.open("rb") as handle:
            for line_no, raw_bytes in enumerate(handle, start=1):
                stripped = raw_bytes.strip()
                if not stripped:
                    continue
                try:
                    record = self._model.model_validate_json(stripped.decode("utf-8"))
                except (UnicodeDecodeError, ValidationError) as exc:
                    logger.warning("Skipping corrupt JSONL line %d in %s: %s", line_no, self._path, exc)
                    continue
                if self._is_valid is not None and not self._is_valid(record):
                    logger.warning(
                        "Skipping corrupt JSONL line %d in %s: non-finite numeric field", line_no, self._path
                    )
                    continue
                loaded.append(record)
        return loaded

    def append(self, alert: AlertModelT) -> None:
        serialized = alert.model_dump_json() + "\n"
        with self._lock:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with self._path.open("a", encoding="utf-8") as handle:
                handle.write(serialized)
                handle.flush()
            self._records.append(alert)

    def list_all(self) -> list[AlertModelT]:
        with self._lock:
            return list(self._records)

    def __len__(self) -> int:
        with self._lock:
            return len(self._records)


@dataclass(frozen=True)
class _WebhookState:
    config: WebhookConfig
    fault_store: _JsonlAlertStore[FaultAlertPayload]
    pipeline_store: _JsonlAlertStore[PipelineAlertPayload]


class _StateHolder:
    def __init__(self, config: WebhookConfig | None) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._state: _WebhookState | None = None

    def _build_state(self) -> _WebhookState:
        active = self._config or _config_from_args()
        return _WebhookState(
            config=active,
            fault_store=_JsonlAlertStore(
                active.runs_dir / ALERTS_FILENAME,
                FaultAlertPayload,
                is_valid=_is_finite_fault_alert,
            ),
            pipeline_store=_JsonlAlertStore(active.runs_dir / PIPELINE_ALERTS_FILENAME, PipelineAlertPayload),
        )

    def get(self) -> _WebhookState:
        if self._state is None:
            with self._lock:
                if self._state is None:
                    self._state = self._build_state()
        return self._state

    def close(self) -> None:
        with self._lock:
            self._state = None

    @asynccontextmanager
    async def lifespan(self, _app: FastAPI) -> AsyncGenerator[None, None]:
        self.get()
        try:
            yield
        finally:
            self.close()


class _WebhookMetricsCollector(Collector):
    def __init__(self, holder: _StateHolder) -> None:
        self._holder = holder

    def collect(self) -> Iterator[Metric]:
        state = self._holder.get()
        faults = state.fault_store.list_all()
        pipelines = state.pipeline_store.list_all()
        yield from _build_fault_metrics(faults)
        yield from _build_pipeline_metrics(pipelines)


def _format_deviations(alert: FaultAlertPayload) -> str:
    if not alert.fitur_menyimpang:
        return "-"
    return ", ".join(f"{f.feature}={f.value:.2f} (ref {f.baseline_mean:.2f})" for f in alert.fitur_menyimpang)


def _build_fault_metrics(faults: list[FaultAlertPayload]) -> Iterator[Metric]:
    yield CounterMetricFamily(
        "labsense_webhook_fault_alerts",
        "Total sensor fault alerts received by webhook",
        value=len(faults),
    )
    by_mote = CounterMetricFamily(
        "labsense_webhook_fault_alerts_by_mote",
        "Sensor fault alerts received per mote",
        labels=["moteid"],
    )
    counts: dict[str, int] = {}
    for alert in faults:
        key = str(alert.moteid)
        counts[key] = counts.get(key, 0) + 1
    for moteid, total in sorted(counts.items(), key=lambda pair: int(pair[0])):
        by_mote.add_metric([moteid], total)
    yield by_mote

    recent = GaugeMetricFamily(
        "labsense_webhook_recent_fault_alert",
        "Latest sensor fault alert payloads (value is fault_score)",
        labels=["alert_id", "moteid", "lokasi", "waktu", "fitur_menyimpang", "model_version", "consecutive_windows"],
    )
    for alert in reversed(faults[-RECENT_ALERT_METRIC_LIMIT:]):
        recent.add_metric(
            [
                alert.alert_id,
                str(alert.moteid),
                f"({alert.lokasi.x:.1f}, {alert.lokasi.y:.1f})",
                alert.waktu.isoformat(),
                _format_deviations(alert),
                alert.model_version,
                str(alert.consecutive_windows),
            ],
            alert.fault_score,
        )
    yield recent


def _build_pipeline_metrics(pipelines: list[PipelineAlertPayload]) -> Iterator[Metric]:
    yield CounterMetricFamily(
        "labsense_webhook_pipeline_alerts",
        "Total pipeline failure alerts received by webhook",
        value=len(pipelines),
    )
    by_task = CounterMetricFamily(
        "labsense_webhook_pipeline_alerts_by_task",
        "Pipeline failure alerts per flow, task, and error type",
        labels=["flow_name", "task_name", "error_type"],
    )
    counts: dict[tuple[str, str, str], int] = {}
    for alert in pipelines:
        key = (alert.flow_name, alert.task_name, alert.error_type)
        counts[key] = counts.get(key, 0) + 1
    for (flow_name, task_name, error_type), total in sorted(counts.items()):
        by_task.add_metric([flow_name, task_name, error_type], total)
    yield by_task

    recent = GaugeMetricFamily(
        "labsense_webhook_recent_pipeline_alert",
        "Latest pipeline failure alert payloads",
        labels=["alert_id", "flow_name", "task_name", "error_type", "message", "run_id", "occurred_at"],
    )
    for alert in reversed(pipelines[-RECENT_ALERT_METRIC_LIMIT:]):
        recent.add_metric(
            [
                alert.alert_id,
                alert.flow_name,
                alert.task_name,
                alert.error_type,
                alert.message,
                alert.run_id,
                alert.occurred_at.isoformat(),
            ],
            1.0,
        )
    yield recent


def _is_finite_fault_alert(payload: FaultAlertPayload) -> bool:
    numbers = [payload.lokasi.x, payload.lokasi.y]
    for feat in payload.fitur_menyimpang:
        numbers.extend((feat.value, feat.baseline_mean))
    return all(math.isfinite(num) for num in numbers)


def _encode_validation_float(num: float) -> float | str:
    return num if math.isfinite(num) else repr(num)


def _register_routes(webhook_app: FastAPI, holder: _StateHolder, registry: CollectorRegistry) -> None:
    @webhook_app.post("/alerts")
    def receive_fault_alert(payload: FaultAlertPayload) -> dict[str, str]:
        if not _is_finite_fault_alert(payload):
            raise HTTPException(status_code=422, detail="Fault alert numeric fields must be finite")
        holder.get().fault_store.append(payload)
        return {"status": "received", "alert_id": payload.alert_id}

    @webhook_app.get("/alerts")
    def list_fault_alerts() -> list[FaultAlertPayload]:
        return holder.get().fault_store.list_all()

    @webhook_app.post("/pipeline-alerts")
    def receive_pipeline_alert(payload: PipelineAlertPayload) -> dict[str, str]:
        holder.get().pipeline_store.append(payload)
        return {"status": "received", "alert_id": payload.alert_id}

    @webhook_app.get("/pipeline-alerts")
    def list_pipeline_alerts() -> list[PipelineAlertPayload]:
        return holder.get().pipeline_store.list_all()

    @webhook_app.get("/health")
    def health() -> dict[str, object]:
        state = holder.get()
        return {"status": "ok", "fault_alerts": len(state.fault_store), "pipeline_alerts": len(state.pipeline_store)}

    @webhook_app.get("/metrics")
    def metrics() -> Response:
        return Response(content=generate_latest(registry), media_type=CONTENT_TYPE_LATEST)


def create_app(config: WebhookConfig | None = None) -> FastAPI:
    holder = _StateHolder(config)
    registry = CollectorRegistry()
    registry.register(_WebhookMetricsCollector(holder))
    webhook_app = FastAPI(title="LabSense Webhook Receiver", version="0.1.0", lifespan=holder.lifespan)
    webhook_app.state.reset = holder.close

    @webhook_app.exception_handler(RequestValidationError)
    async def render_validation_error(_request: Request, exc: RequestValidationError) -> JSONResponse:
        detail = jsonable_encoder(exc.errors(), custom_encoder={float: _encode_validation_float})
        return JSONResponse(status_code=422, content={"detail": detail})

    _register_routes(webhook_app, holder, registry)
    return webhook_app


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="labsense-webhook")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--runs-dir", type=Path, default=None)
    return parser


def _config_from_args(args: argparse.Namespace | None = None) -> WebhookConfig:
    ns = args or argparse.Namespace(runs_dir=None)
    return WebhookConfig(
        runs_dir=ns.runs_dir if ns.runs_dir is not None else Path(os.getenv("WEBHOOK_RUNS_DIR", "runs")),
    )


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = _build_arg_parser().parse_args(argv)
    host = args.host or os.getenv("WEBHOOK_HOST", "0.0.0.0")
    port = args.port if args.port is not None else int(os.getenv("WEBHOOK_PORT", "8090"))
    if not (0 < port <= 65535):
        raise ValueError("port must be between 1 and 65535")
    uvicorn.run(create_app(_config_from_args(args)), host=host, port=port)


app = create_app()


if __name__ == "__main__":
    main()
