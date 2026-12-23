import argparse
import asyncio
from collections import deque
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import math
import os
from pathlib import Path
import threading
import time
from typing import Any, Generic, TypeVar
from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
import httpx
from prometheus_client.parser import text_string_to_metric_families
from prometheus_client.samples import Sample
from pydantic import BaseModel, ValidationError
import uvicorn
from labsense.contracts import FaultAlertPayload, PipelineAlertPayload

logger = logging.getLogger(__name__)

ALERTS_FILENAME = "alerts.jsonl"
PIPELINE_ALERTS_FILENAME = "pipeline_alerts.jsonl"
DEFAULT_INGESTOR_METRICS_URL = "http://localhost:8001/metrics"
DEFAULT_PREDICTOR_METRICS_URL = "http://localhost:8000/metrics"
DEFAULT_RECENT_ALERT_LIMIT = 50
DEFAULT_SCRAPE_TIMEOUT_SECONDS = 1.5
DEFAULT_FETCH_TIMEOUT_MS = 5000
RATE_WINDOW_SECONDS = 30.0
MIN_RATE_SAMPLE_SECONDS = 1.0
DASHBOARD_PATH = Path(__file__).with_name("dashboard.html")

AlertModelT = TypeVar("AlertModelT", bound=BaseModel)

__all__ = ["DASHBOARD_PATH", "WebhookConfig", "app", "create_app", "main"]


@dataclass(frozen=True)
class WebhookConfig:
    runs_dir: Path = Path("runs")
    ingestor_metrics_url: str = DEFAULT_INGESTOR_METRICS_URL
    predictor_metrics_url: str = DEFAULT_PREDICTOR_METRICS_URL
    scrape_timeout_seconds: float = DEFAULT_SCRAPE_TIMEOUT_SECONDS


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


class _RateTracker:
    def __init__(self, window_seconds: float = RATE_WINDOW_SECONDS) -> None:
        self._lock = threading.Lock()
        self._window_seconds = window_seconds
        self._samples: deque[tuple[float, float]] = deque()

    def _window_rate(self) -> float:
        if len(self._samples) < 2:
            return 0.0
        oldest_time, oldest_total = self._samples[0]
        newest_time, newest_total = self._samples[-1]
        elapsed = newest_time - oldest_time
        return round((newest_total - oldest_total) / elapsed, 2) if elapsed > 0.0 else 0.0

    def _should_reset(self, current_total: float, now: float) -> bool:
        if not self._samples:
            return True
        last_time, last_total = self._samples[-1]
        return current_total < last_total or (now - last_time) > self._window_seconds

    def observe(self, current_total: float, now: float) -> float:
        with self._lock:
            if not (math.isfinite(current_total) and math.isfinite(now)):
                return self._window_rate()
            if self._samples and now < self._samples[-1][0]:
                return self._window_rate()
            if self._should_reset(current_total, now):
                self._samples.clear()
                self._samples.append((now, current_total))
                return 0.0
            if now - self._samples[-1][0] >= MIN_RATE_SAMPLE_SECONDS:
                self._samples.append((now, current_total))
                cutoff = now - self._window_seconds
                while len(self._samples) > 2 and self._samples[0][0] < cutoff:
                    self._samples.popleft()
            return self._window_rate()


@dataclass
class _HistogramAccumulator:
    metric_prefix: str
    total_sum: float = 0.0
    total_count: float = 0.0
    inf_count: float = 0.0
    buckets_invalid: bool = False
    bucket_counts: dict[float, float] = field(default_factory=dict)

    def observe_sample(self, sample: Sample) -> None:
        if sample.name == f"{self.metric_prefix}_sum":
            self.total_sum += sample.value
            return
        if sample.name == f"{self.metric_prefix}_count":
            self.total_count += sample.value
            return
        if sample.name != f"{self.metric_prefix}_bucket":
            return
        bound_raw = sample.labels.get("le")
        if bound_raw == "+Inf":
            self.inf_count += sample.value
            return
        if bound_raw is None:
            return
        bound = float(bound_raw)
        if math.isfinite(bound) and math.isfinite(sample.value):
            self.bucket_counts[bound] = self.bucket_counts.get(bound, 0.0) + sample.value
        else:
            self.buckets_invalid = True

    def mean_ms(self) -> float | None:
        if not (math.isfinite(self.total_sum) and math.isfinite(self.total_count)) or self.total_count <= 0.0:
            return None
        return round((self.total_sum / self.total_count) * 1000.0, 2)

    def quantile_ms(self, quantile: float) -> float | None:
        total = self.inf_count if self.inf_count else self.total_count
        if self.buckets_invalid or not math.isfinite(total) or total <= 0.0 or not self.bucket_counts:
            return None
        rank = quantile * total
        prev_bound, prev_count = 0.0, 0.0
        for bound, cum_count in sorted(self.bucket_counts.items()):
            if cum_count >= rank:
                bucket_count = cum_count - prev_count
                estimate = (
                    prev_bound
                    if bucket_count <= 0.0
                    else prev_bound + (bound - prev_bound) * ((rank - prev_count) / bucket_count)
                )
                return round(estimate * 1000.0, 2)
            prev_bound, prev_count = bound, cum_count
        return round(prev_bound * 1000.0, 2)


@dataclass
class _PredictorSamples:
    predictions_total: int = 0
    predicted_faults: dict[str, int] = field(default_factory=dict)
    detected_faults: dict[str, int] = field(default_factory=dict)
    drift_psi: dict[str, float] = field(default_factory=dict)
    latency: _HistogramAccumulator = field(
        default_factory=lambda: _HistogramAccumulator("labsense_prediction_latency_seconds")
    )

    def observe(self, sample: Sample) -> None:
        if sample.name == "labsense_predictions_total":
            count = int(sample.value)
            self.predictions_total += count
            if (sample.labels.get("is_fault") or "").lower() == "true":
                _add_count(self.predicted_faults, sample.labels.get("moteid", "unknown"), count)
            return
        if sample.name == "labsense_faults_detected_total":
            _add_count(self.detected_faults, sample.labels.get("moteid", "unknown"), int(sample.value))
            return
        if sample.name == "labsense_drift_psi":
            if math.isfinite(sample.value):
                self.drift_psi[sample.labels.get("feature", "unknown")] = round(sample.value, 4)
            return
        self.latency.observe_sample(sample)


@dataclass(frozen=True)
class _WebhookState:
    config: WebhookConfig
    fault_store: _JsonlAlertStore[FaultAlertPayload]
    pipeline_store: _JsonlAlertStore[PipelineAlertPayload]
    rate_tracker: _RateTracker
    clock_fn: Callable[[], float]
    scrape_fn: Callable[[str], str] | None = None
    http_client: httpx.Client | None = None

    def scrape(self, url: str) -> str:
        if self.scrape_fn is not None:
            return self.scrape_fn(url)
        if self.http_client is None:
            raise RuntimeError("HTTP scrape client is not initialized")
        response = self.http_client.get(url)
        response.raise_for_status()
        return response.text


class _StateHolder:
    def __init__(
        self, config: WebhookConfig | None, scrape_fn: Callable[[str], str] | None, clock_fn: Callable[[], float]
    ) -> None:
        self._config = config
        self._scrape_fn = scrape_fn
        self._clock_fn = clock_fn
        self._lock = threading.Lock()
        self._state: _WebhookState | None = None

    def _build_state(self) -> _WebhookState:
        active = self._config or _config_from_args()
        _validate_config(active)
        client = (
            None
            if self._scrape_fn is not None
            else httpx.Client(timeout=active.scrape_timeout_seconds, follow_redirects=True)
        )
        return _WebhookState(
            config=active,
            fault_store=_JsonlAlertStore(
                active.runs_dir / ALERTS_FILENAME,
                FaultAlertPayload,
                is_valid=_is_finite_fault_alert,
            ),
            pipeline_store=_JsonlAlertStore(active.runs_dir / PIPELINE_ALERTS_FILENAME, PipelineAlertPayload),
            rate_tracker=_RateTracker(),
            clock_fn=self._clock_fn,
            scrape_fn=self._scrape_fn,
            http_client=client,
        )

    def get(self) -> _WebhookState:
        if self._state is None:
            with self._lock:
                if self._state is None:
                    self._state = self._build_state()
        return self._state

    def close(self) -> None:
        with self._lock:
            state, self._state = self._state, None
        if state is not None and state.http_client is not None:
            state.http_client.close()

    @asynccontextmanager
    async def lifespan(self, _app: FastAPI) -> AsyncGenerator[None, None]:
        self.get()
        try:
            yield
        finally:
            self.close()


def _validate_url(field_name: str, raw_url: str) -> None:
    try:
        parsed = httpx.URL(raw_url)
    except httpx.InvalidURL as exc:
        raise ValueError(f"{field_name} is not a valid HTTP URL: {exc}") from exc
    if parsed.scheme not in {"http", "https"} or not parsed.host:
        raise ValueError(f"{field_name} must be an http:// or https:// URL with a host")


def _validate_config(config: WebhookConfig) -> None:
    if not math.isfinite(config.scrape_timeout_seconds) or config.scrape_timeout_seconds <= 0.0:
        raise ValueError("scrape_timeout_seconds must be a positive finite number")
    _validate_url("ingestor_metrics_url", config.ingestor_metrics_url)
    _validate_url("predictor_metrics_url", config.predictor_metrics_url)


def _is_finite_fault_alert(payload: FaultAlertPayload) -> bool:
    numbers = [payload.lokasi.x, payload.lokasi.y]
    for feat in payload.fitur_menyimpang:
        numbers.extend((feat.value, feat.baseline_mean))
    return all(math.isfinite(num) for num in numbers)


def _encode_validation_float(num: float) -> float | str:
    return num if math.isfinite(num) else repr(num)


def _sort_mote_counts(counts: dict[str, int]) -> dict[str, int]:
    return dict(sorted(counts.items(), key=lambda pair: (int(pair[0]) if pair[0].isdigit() else 9999, pair[0])))


def _add_count(counts: dict[str, int], key: str, delta: int) -> None:
    if delta > 0:
        counts[key] = counts.get(key, 0) + delta


def _parse_ingestor_metrics(metrics_text: str, rate_tracker: _RateTracker, now: float) -> dict[str, Any]:
    valid_total = 0.0
    dlq_by_reason: dict[str, int] = {}
    latency = _HistogramAccumulator("labsense_ingest_batch_latency_seconds")
    for sample in (s for fam in text_string_to_metric_families(metrics_text) for s in fam.samples):
        if sample.name == "labsense_ingest_valid_total":
            valid_total += sample.value
        elif sample.name == "labsense_ingest_dlq_total":
            _add_count(dlq_by_reason, sample.labels.get("reason", "unknown"), int(sample.value))
        else:
            latency.observe_sample(sample)
    dlq_total = sum(dlq_by_reason.values())
    total_seen = valid_total + dlq_total
    return {
        "status": "up",
        "error": None,
        "valid_total": int(valid_total),
        "dlq_total": dlq_total,
        "dlq_rate_pct": round((dlq_total / total_seen) * 100.0, 2) if total_seen > 0.0 else 0.0,
        "dlq_by_reason": dict(sorted(dlq_by_reason.items())),
        "ingest_rate_per_sec": rate_tracker.observe(valid_total, now),
        "batch_latency_avg_ms": latency.mean_ms(),
        "batch_latency_p95_ms": latency.quantile_ms(0.95),
    }


def _parse_predictor_metrics(metrics_text: str) -> dict[str, Any]:
    parsed = _PredictorSamples()
    for sample in (s for fam in text_string_to_metric_families(metrics_text) for s in fam.samples):
        parsed.observe(sample)
    faults_by_mote = _sort_mote_counts(parsed.detected_faults or parsed.predicted_faults)
    return {
        "status": "up",
        "error": None,
        "predictions_total": parsed.predictions_total,
        "fault_predictions_total": sum(faults_by_mote.values()),
        "faults_by_mote": faults_by_mote,
        "latency_avg_ms": parsed.latency.mean_ms(),
        "latency_p99_ms": parsed.latency.quantile_ms(0.99),
        "drift_psi": dict(sorted(parsed.drift_psi.items())),
    }


def _scrape_ingestor(state: _WebhookState) -> dict[str, Any]:
    try:
        scraped_at = state.clock_fn()
        return _parse_ingestor_metrics(state.scrape(state.config.ingestor_metrics_url), state.rate_tracker, scraped_at)
    except (httpx.HTTPError, httpx.InvalidURL, ValueError, OverflowError) as exc:
        return {
            "status": "unreachable",
            "error": str(exc),
            "valid_total": None,
            "dlq_total": None,
            "dlq_rate_pct": None,
            "dlq_by_reason": {},
            "ingest_rate_per_sec": None,
            "batch_latency_avg_ms": None,
            "batch_latency_p95_ms": None,
        }


def _scrape_predictor(state: _WebhookState) -> dict[str, Any]:
    try:
        return _parse_predictor_metrics(state.scrape(state.config.predictor_metrics_url))
    except (httpx.HTTPError, httpx.InvalidURL, ValueError, OverflowError) as exc:
        return {
            "status": "unreachable",
            "error": str(exc),
            "predictions_total": None,
            "fault_predictions_total": None,
            "faults_by_mote": {},
            "latency_avg_ms": None,
            "latency_p99_ms": None,
            "drift_psi": {},
        }


def _build_alert_summary(state: _WebhookState) -> dict[str, Any]:
    faults = state.fault_store.list_all()
    pipelines = state.pipeline_store.list_all()
    faults_by_mote: dict[str, int] = {}
    for alert in faults:
        _add_count(faults_by_mote, str(alert.moteid), 1)
    return {
        "fault_total": len(faults),
        "pipeline_total": len(pipelines),
        "faults_by_mote": _sort_mote_counts(faults_by_mote),
        "recent_faults": [alert.model_dump(mode="json") for alert in reversed(faults[-DEFAULT_RECENT_ALERT_LIMIT:])],
        "recent_pipeline": [
            alert.model_dump(mode="json") for alert in reversed(pipelines[-DEFAULT_RECENT_ALERT_LIMIT:])
        ],
    }


def _register_alert_routes(webhook_app: FastAPI, holder: _StateHolder) -> None:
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


def _register_observability_routes(webhook_app: FastAPI, holder: _StateHolder) -> None:
    @webhook_app.get("/health")
    def health() -> dict[str, object]:
        state = holder.get()
        return {"status": "ok", "fault_alerts": len(state.fault_store), "pipeline_alerts": len(state.pipeline_store)}

    @webhook_app.get("/metrics-summary")
    async def metrics_summary() -> dict[str, Any]:
        state = holder.get()
        ingestor, predictor = await asyncio.gather(
            asyncio.to_thread(_scrape_ingestor, state), asyncio.to_thread(_scrape_predictor, state)
        )
        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "ingestor": ingestor,
            "predictor": predictor,
            "alerts": _build_alert_summary(state),
        }

    @webhook_app.get("/dashboard", response_class=HTMLResponse)
    def dashboard() -> str:
        timeout_ms = max(DEFAULT_FETCH_TIMEOUT_MS, math.ceil(holder.get().config.scrape_timeout_seconds * 1000) + 2000)
        template = DASHBOARD_PATH.read_text(encoding="utf-8")
        return template.replace(
            f'data-fetch-timeout-ms="{DEFAULT_FETCH_TIMEOUT_MS}"',
            f'data-fetch-timeout-ms="{timeout_ms}"',
            1,
        )


def create_app(
    config: WebhookConfig | None = None,
    scrape_fn: Callable[[str], str] | None = None,
    clock_fn: Callable[[], float] = time.monotonic,
) -> FastAPI:
    if config is not None:
        _validate_config(config)
    holder = _StateHolder(config, scrape_fn, clock_fn)
    webhook_app = FastAPI(title="LabSense Webhook Receiver", version="0.1.0", lifespan=holder.lifespan)
    webhook_app.state.reset = holder.close

    @webhook_app.exception_handler(RequestValidationError)
    async def render_validation_error(_request: Request, exc: RequestValidationError) -> JSONResponse:
        detail = jsonable_encoder(exc.errors(), custom_encoder={float: _encode_validation_float})
        return JSONResponse(status_code=422, content={"detail": detail})

    _register_alert_routes(webhook_app, holder)
    _register_observability_routes(webhook_app, holder)
    return webhook_app


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="labsense-webhook")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--runs-dir", type=Path, default=None)
    parser.add_argument("--ingestor-metrics-url", default=None)
    parser.add_argument("--predictor-metrics-url", default=None)
    parser.add_argument("--scrape-timeout", type=float, default=None)
    return parser


def _config_from_args(args: argparse.Namespace | None = None) -> WebhookConfig:
    ns = args or argparse.Namespace(
        runs_dir=None, ingestor_metrics_url=None, predictor_metrics_url=None, scrape_timeout=None
    )
    return WebhookConfig(
        runs_dir=ns.runs_dir if ns.runs_dir is not None else Path(os.getenv("WEBHOOK_RUNS_DIR", "runs")),
        ingestor_metrics_url=ns.ingestor_metrics_url
        if ns.ingestor_metrics_url is not None
        else os.getenv("INGESTOR_METRICS_URL", DEFAULT_INGESTOR_METRICS_URL),
        predictor_metrics_url=ns.predictor_metrics_url
        if ns.predictor_metrics_url is not None
        else os.getenv("PREDICTOR_METRICS_URL", DEFAULT_PREDICTOR_METRICS_URL),
        scrape_timeout_seconds=ns.scrape_timeout
        if ns.scrape_timeout is not None
        else float(os.getenv("WEBHOOK_SCRAPE_TIMEOUT_SECONDS", str(DEFAULT_SCRAPE_TIMEOUT_SECONDS))),
    )


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = _build_arg_parser().parse_args(argv)
    host = args.host if args.host is not None else os.getenv("WEBHOOK_HOST", "0.0.0.0")
    port = args.port if args.port is not None else int(os.getenv("WEBHOOK_PORT", "8090"))
    if not (0 < port <= 65535):
        raise ValueError("port must be between 1 and 65535")
    uvicorn.run(create_app(_config_from_args(args)), host=host, port=port)


app = create_app()


if __name__ == "__main__":
    main()
