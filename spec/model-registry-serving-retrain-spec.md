# Specification: Model, Registry, Serving & Retrain Loop

**Role:** Model, Registry, Serving & Retrain Loop (MLOps)
**Domain Context:** Automated DataOps–MLOps loop monitoring 54 Mica2Dot environmental sensors in a research lab (Intel Berkeley Research Lab dataset, `2004-02-28` to `2004-03-23`, ~31 s sampling cadence, aggregated into UTC 5-minute windows). The model answers per sensor per 5-minute window whether readings originate from a faulty sensor (`fault_score`, `is_fault`), while ignoring lab-wide environmental shifts. During live replay, the streamer accelerates event time by `>= 60x` (1 hour of sensor data per real minute).
**Upstream Dependencies:** Feature Store (historical & online features), Drift Monitor trigger, Chaos truth log (for evaluation)
**Downstream Consumers:** Webhook alert receiver (`/alerts`), Prometheus scraper (`predictor:8000/metrics`), Grafana operational dashboard

---

## 1. Scope & Non-Goals

### In Scope
1. Sensor fault detection model selection, training, and `fault_score` threshold calibration (plus joint canary labeling with DataOps).
2. Reproducible tracked training logging parameters, feature list, data version, canary metrics, model artifact, and `DriftReferenceManifest` to MLflow.
3. Model Registry lifecycle management (`candidate`, `production`, `archived`) with atomic promotion and rollback.
4. Prediction HTTP service loading the active `production` model, serving single and batch predictions, and exposing Prometheus operational metrics.
5. Event-time-aware fault alerting engine dispatching `FaultAlertPayload` to the Webhook receiver (accounting for `>= 60x` streamer time compression).
6. Automated retrain-and-gate loop: train challenger on recent gate-passed data, evaluate on canary set, promote only if gate passes, preserve previous production model as `archived`.
7. Containerizing / wiring the prediction service into the one-command runtime stack (`docker-compose.yml`) so Prometheus scrapes `predictor:8000`.
8. Verification tests covering baseline serving/training plus chaos cases **C03** (single-sensor slow drift) and **C05** (global drift: no fault alerts, retrain + gate triggered), and supporting C01/C02/C04/C06 model behavior checks.
9. Architecture Decision Records (ADRs) for Model, Registry, and Serving/Alerting, plus report sections on model choice, features, metrics, threshold calibration, and MLOps testing.

### Out of Scope (Non-Goals)
- Raw data ingestion, Kafka/Redpanda broker, DLQ, or raw Parquet storage (owned by Ingestion).
- Quality Gate rules, feature computation formulas, Feature Store internals, or orchestration DAG scheduling (owned by DataOps).
- Webhook receiver implementation, Prometheus server config, or Grafana dashboard provisioning (owned by Ingestion; already provisioned to scrape `predictor:8000`).
- Modifying frozen contract schemas in `labsense.contracts` without cross-team agreement.

---

## 2. External Contracts & Interfaces

### Inputs
- **Training & Canary Features:** Point-in-time historical feature DataFrames from the Feature Store containing `MODEL_FEATURE_COLUMNS` (`temp_diff_nb`, `temp_diff_nb_roll3`, `temp_slope_15m`, `temp_step_5m`, `temp_std_5m`, `hum_diff_nb`, `nb_active_count`), plus `moteid`, `window_start`, and `x`, `y`.
- **Online Features (Serving):** Retrieved from the Feature Store by `moteid` (or accepted inline via `PredictRequest.features` when provided).
- **Retrain Trigger:** Invoked by the orchestrator when `drift_detected == True` and `quality_guard_passed == True`, receiving recent gate-passed feature data and the canary set.

### Outputs
- **MLflow Tracking & Registry (`http://mlflow:5000` / `http://localhost:5000`):**
  - Model name: `labsense-fault-detector` (configurable).
  - Logged per run: model hyperparameters, `MODEL_FEATURE_COLUMNS`, deterministic `data_version` (e.g., hash/interval identifier of training data), calibrated `fault_score` threshold, canary F1, canary global-drift false-positive rate (C05 FPR), serialized model artifact, and `DriftReferenceManifest` JSON artifact (`drift_reference/reference_stats.json`).
  - Registry states/aliases: `candidate`, `production`, `archived`.
- **Prediction HTTP API (Port `8000`, Compose service name `predictor`):**
  - `GET /health` -> `200 OK` with `{"status": "ok", "model_version": "<active_version>"}` (or non-200 / degraded status if no model is loaded).
  - `POST /predict` -> Accepts `PredictRequest`, returns `PredictResponse` (`moteid`, `window_start`, `fault_score` in `[0.0, 1.0]`, `is_fault`, `deviating_features`, `model_version`).
  - `POST /predict/batch` -> Accepts `PredictBatchRequest` (`min_length=1`), returns `PredictBatchResponse`.
  - `GET /metrics` -> Prometheus exposition format including at minimum:
    - `labsense_predictions_total{moteid, is_fault}` (Counter)
    - `labsense_prediction_latency_seconds` (Histogram)
- **Fault Alert Webhook (`POST /alerts` on `http://webhook:8090/alerts`):**
  - Payload strictly conforms to `FaultAlertPayload`: `alert_id`, `alert_type="possible_sensor_fault"`, `moteid` (`1..54`), `lokasi` (`SensorLocation(x, y)`), `waktu` (`UtcDatetime`), `fitur_menyimpang` (`list[DeviatingFeature]` with `feature`, `value`, `baseline_mean`), `fault_score` (`0.0..1.0`), `model_version`, `consecutive_windows` (`>= 1`).

---

## 3. Functional Requirements & Invariants

### 3.1 Fault Detection Model & Threshold Calibration
- Answers per sensor per 5-minute window: *"Is this reading likely from a faulty sensor?"* returning continuous `fault_score` in `[0.0, 1.0]` and boolean `is_fault = (fault_score >= threshold)`.
- **Semantic Discrimination Invariant (Core LabSense Requirement):**
  - Must detect single-sensor faults: offset (C01), spike (C02), and gradual single-sensor drift (C03).
  - Must NOT raise false fault positives during lab-wide changes: global noise (C04), global temperature drift such as AC failure (C05), or neighbor sensor dropout (C06).
- Threshold MUST be selected via a documented, reproducible calibration procedure on the canary/validation set (not an arbitrary magic constant) and stored with the model artifact/run metadata.
- Every prediction flagged as faulty (or scored) MUST populate `deviating_features` (`DeviatingFeature`: feature name, observed value, baseline mean) so alerts are actionable.

### 3.2 Tracked Training & Model Registry
- Every training run MUST be reproducible (fixed random seed) and log: parameters, feature list, data version, threshold, canary F1, canary C05 FPR, model artifact, and `DriftReferenceManifest`.
- Newly trained models are registered with status/alias `candidate`—never promoted directly to `production` without passing the promotion gate.
- **Atomic Promotion & Rollback Invariant:**
  - Promoting a `candidate` version to `production` MUST transition the previous `production` version to `archived` (never delete it).
  - Rollback MUST restore the most recent `archived` version back to `production` without retraining.
  - The active `DriftReferenceManifest` updates **only** when a model is promoted to `production`.

### 3.3 Prediction Service
- Must load the active `production` model (and its calibrated threshold and baseline feature stats) from the Model Registry on startup, and support reloading when a new version is promoted.
- Must validate all incoming requests against `PredictRequest` / `PredictBatchRequest` (rejecting invalid `moteid`, naive timestamps, or non-5-minute-aligned `window_start` with HTTP `422`).
- If `PredictRequest.features` is omitted, the service MUST fetch the sensor's latest online features from the Feature Store; if features are unavailable for that `moteid`, return a clear client/upstream error (never crash or silently fabricate zeros).
- Must record `labsense_predictions_total` and `labsense_prediction_latency_seconds` on every scored item (both `/predict` and `/predict/batch`).
- Must run as the `predictor` service on port `8000` in the Compose stack so the pre-configured Prometheus scrape job succeeds out of the box.

### 3.4 Event-Time Alerting
- **Time-Compression Invariant:** All alert rules (consecutive fault windows, cooldown suppression) MUST be evaluated in **event time** (`PredictResponse.window_start`), NEVER wall-clock time (`datetime.now()`), because the streamer replays at `>= 60x` speed (1 hour of sensor data per real minute).
- Alert firing policy:
  - Suppress isolated single-window blips unless `fault_score` exceeds a documented severe-fault override threshold; otherwise require `N` consecutive faulty 5-minute windows (`consecutive_windows >= 2`) for the same `moteid`.
  - Enforce an event-time cooldown window (e.g., 30 event-time minutes) per `moteid` after firing an alert to prevent alert storms.
  - Reset a sensor's fault streak when a non-faulty window arrives for that `moteid`.
- Alerts MUST be delivered via HTTP `POST` to the Webhook `/alerts` endpoint with retry/error logging so a transient webhook outage does not crash the predictor.

### 3.5 Retrain & Promotion Gate Loop
- Trains a challenger model on recent gate-passed clean features (never quarantined/dropped data) and evaluates both challenger and current champion on the fixed canary set.
- **Promotion Gate Invariants (all required to promote):**
  1. Challenger canary F1 `>= min_f1` (e.g., `0.80`) AND `>= champion_f1` (or within documented non-regression tolerance).
  2. Challenger canary global-drift FPR (C05) `<= max_c05_fpr` (ensuring retraining on drifted data does not degrade global-vs-local discrimination).
- Returns a structured `GateDecision` (`promoted`, `challenger_version`, `challenger_f1`, `champion_f1`, `reason`).
- If the gate rejects the challenger, the current `production` model and its `DriftReferenceManifest` MUST remain untouched.

---

## 4. Chaos & Robustness Scenarios (Relevant to This Role)

| ID | Fault Type | Scenario Definition | Required MLOps Behavior |
| :--- | :--- | :--- | :--- |
| **C01** | Single-sensor offset | One sensor's temperature reads constantly several °C higher than neighbors (miscalibration). | Detect as faulty (`is_fault == True`) and emit `FaultAlertPayload` for the target `moteid`. |
| **C02** | Single-sensor spike | One sensor's temperature occasionally jumps sharply high, then returns to normal. | High `fault_score` on spike windows; alert policy suppresses isolated non-severe blips or fires on severe/sustained spikes per documented rule. |
| **C03** | Single-sensor slow drift | One sensor's temperature drifts gradually upward over time (degrading sensor). | Detect as faulty (`is_fault == True`) once drift crosses threshold and emit `FaultAlertPayload` matching the chaos truth log; unaffected motes remain healthy. |
| **C04** | Global random noise | Small random noise added to all sensors simultaneously. | Model must not be oversensitive; avoid false fault alert storms. |
| **C05** | Global drift (semantic) | Temperature rises across all sensors together (e.g., lab AC off — room change, not sensor fault). | **Zero fault alerts** (`is_fault == False`); drift detection triggers retrain + canary gate evaluation and records a `GateDecision`. |
| **C06** | Sensor dropout (semantic) | One or more sensors stop sending data. | **Zero false fault alerts** on neighboring sensors. |

---

## 5. Verifiable Acceptance Criteria

| ID | Criterion | Pass Condition |
| :--- | :--- | :--- |
| **AC-M1** | Tracked training reproducibility | Running training twice with the same data and seed produces identical canary F1 and logs params, features, `data_version`, threshold, canary F1, model artifact, and `DriftReferenceManifest` in MLflow. |
| **AC-M2** | Registry lifecycle & rollback | Register -> `candidate`; promote -> `production` (prior `production` becomes `archived`); rollback -> prior `archived` restored to `production` and loaded by serving. |
| **AC-M3** | Prediction API & contract enforcement | `/health`, `/predict`, `/predict/batch`, and `/metrics` return `200`; `fault_score` is in `[0.0, 1.0]`; naive timestamps or non-5-min `window_start` return `422`; Prometheus counters increment accurately. |
| **AC-M4** | Event-time alert compression & cooldown | Under `>= 60x` replay, 2 consecutive faulty windows (5 event-minutes apart, ~5 real seconds apart) fire exactly 1 `FaultAlertPayload` (HTTP `200` at `/alerts`), and subsequent faults within the event-time cooldown are suppressed. |
| **AC-M5** | Single-sensor slow drift (C03) | Injecting gradual temperature drift on one target mote results in `is_fault == True` and a `FaultAlertPayload` naming the target `moteid` and `temp_diff_nb` (matching truth log) without faulting unaffected motes. |
| **AC-M6** | Global drift discrimination & retrain gate (C05) | Injecting lab-wide temperature drift across all motes produces **zero** fault alerts (`is_fault == False`), while drift detection triggers retrain + gate evaluation and records a `GateDecision`. |
| **AC-M7** | Gate rejection safety | A degraded challenger (canary F1 below threshold or high C05 FPR) is rejected (`promoted == False`), leaving the `production` alias and active `DriftReferenceManifest` unchanged. |
| **AC-M8** | One-command runtime integration | `docker compose up -d --build` starts `predictor` healthy on port `8000` and Prometheus scrapes `predictor:8000/metrics` as `UP`. |
| **AC-M9** | Documentation & deliverables | ADRs `ADR-08` (Model, Training & Registry) and `ADR-09` (Serving, Metrics & Alerting) each document choice, alternatives, rationale, and consequences; report covers model method, features, metrics, threshold calibration, and baseline + C03/C05 test techniques, criteria, and results; automated tests pass. |
