import time
from fastapi import FastAPI
from prometheus_client import Counter, Histogram, make_asgi_app
from labsense.contracts import (
    PredictBatchRequest,
    PredictBatchResponse,
    PredictRequest,
    PredictResponse,
)

app = FastAPI(title="LabSense Fault Predictor", version="0.1.0")
app.mount("/metrics", make_asgi_app())

PREDICTIONS_TOTAL = Counter(
    "labsense_predictions_total",
    "Total predictions served per mote and fault status",
    labelnames=("moteid", "is_fault"),
)
PREDICTION_LATENCY = Histogram(
    "labsense_prediction_latency_seconds",
    "Prediction latency in seconds",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5),
)

ACTIVE_MODEL_VERSION = "stub-v0"
STUB_FAULT_SCORE = 0.1


def _score_request(req: PredictRequest) -> PredictResponse:
    start = time.perf_counter()
    is_fault = False
    response = PredictResponse(
        moteid=req.moteid,
        window_start=req.window_start,
        fault_score=STUB_FAULT_SCORE,
        is_fault=is_fault,
        deviating_features=[],
        model_version=ACTIVE_MODEL_VERSION,
    )
    PREDICTIONS_TOTAL.labels(moteid=str(req.moteid), is_fault=str(is_fault).lower()).inc()
    PREDICTION_LATENCY.observe(time.perf_counter() - start)
    return response


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "model_version": ACTIVE_MODEL_VERSION}


@app.post("/predict", response_model=PredictResponse)
def predict(request: PredictRequest) -> PredictResponse:
    return _score_request(request)


@app.post("/predict/batch", response_model=PredictBatchResponse)
def predict_batch(request: PredictBatchRequest) -> PredictBatchResponse:
    return PredictBatchResponse(predictions=[_score_request(item) for item in request.items])
