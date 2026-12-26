# Specification: Data Quality, Features & Orchestration

**Role:** Data Quality, Features & Orchestration (DataOps)
**Domain Context:** Automated DataOps–MLOps loop monitoring 54 Mica2Dot environmental sensors in a research lab (Intel Berkeley Research Lab dataset, `2004-02-28` to `2004-03-23`). Each sensor records roughly every **31 seconds** (~116 readings/hour, ~9–10 readings per 5-minute window): `temperature` (°C), `humidity` (%), `light` (lux), and `voltage` (V), with 2D lab coordinates `(x, y)` in meters. The platform must distinguish individual faulty sensors from lab-wide environmental changes and adapt automatically.
**Upstream Dependency:** Ingestion platform (live Redpanda stream -> UTC event-time Parquet lake + sensor coordinates)
**Downstream Consumers:** Model training, prediction serving, drift-triggered retraining, and operational webhook receiver

---

## 1. Scope & Non-Goals

### In Scope
1. Chronological dataset splitting (training, canary, and stream replay segments) with documented rationale.
2. Automated Quality Gate with `>= 8` explicit rules and deterministic `pass` / `quarantine` / `drop` outcomes.
3. 5-minute feature pipeline with spatial neighbor logic (`temp_diff_nb`, `hum_diff_nb`, rolling/slope/step features).
4. Shared Feature Store serving identical feature definitions to training (point-in-time historical retrieval) and serving (online retrieval).
5. Scheduled, idempotent orchestration pipeline with retry, backfill, and failure alerting.
6. Statistical drift monitoring comparing current feature distributions against the active production model's reference distribution.
7. Verification tests covering baseline behavior plus chaos cases **C08** (duplicates) and **C11** (orchestration failure), and **C05** (global drift detection side).
8. Architecture Decision Records (ADRs) for Quality Gate, Feature Store, Orchestrator, and Drift Monitor, plus report sections on data split and DataOps testing.

### Out of Scope (Non-Goals)
- Streaming replay, fault injection, Kafka/Redpanda broker management, or DLQ routing (owned by Ingestion).
- Model training algorithms, hyperparameter tuning, MLflow registry promotion logic, prediction API serving, or fault alert rules (owned by MLOps).
- Webhook server implementation or Grafana/Prometheus infrastructure (owned by Ingestion).
- Modifying frozen contract schemas in `labsense.contracts` without cross-team agreement.

---

## 2. External Contracts & Interfaces

### Inputs
- **Raw Sensor Lake:** Hive-partitioned Zstd Parquet under `RAW_STORAGE_ROOT` (`data/raw`), layout `event_date=YYYY-MM-DD/event_hour=HH/batch_*.parquet`.
  - Schema: `event_id` (string), `event_time` (UTC timestamp), `send_time` (UTC timestamp), `epoch` (int64), `moteid` (int64, `1..54`), `temperature` (float64), `humidity` (float64), `light` (float64), `voltage` (float64).
- **Historical Raw Source (Offline Splitting):** Intel Berkeley Lab `data.txt` (space-delimited: `date`, `time`, `epoch`, `moteid`, `temperature`, `humidity`, `light`, `voltage`; actual dataset dates `2004-02-28` to `2004-03-23`).
- **Sensor Coordinates:** `mote_locs.txt` (`moteid`, `x`, `y` in meters for motes `1..54`).
- **Active Reference Distribution:** `DriftReferenceManifest` artifact bound to the active `production` model in MLflow.

### Outputs
- **Chronological Splits:** Non-overlapping time-ordered train, canary, and stream replay datasets (stream split preserves raw/corrupt rows for live replay) persisted as part of the repository deliverables so the full stack can start from a clean state with one command.
- **Curated & Quarantined Data:** Written under `CLEAN_STORAGE_ROOT` (`data/clean`) and `QUARANTINE_STORAGE_ROOT` (`data/quarantine`), partitioned by UTC `event_time`, accompanied by a structured `QualityReport` (counts per action and per rule).
- **Feature Windows:** Rows conforming strictly to `FeatureWindowRow`:
  - Keys: `moteid` (`1..54`), `window_start` (`UtcDatetime`, aligned to UTC 5-minute boundary: minutes in `{00, 05, ..., 55}`, seconds = 0, microseconds = 0).
  - `FEATURE_COLUMNS`: `temp_mean_5m`, `temp_std_5m` (`>= 0`), `temp_diff_nb`, `temp_diff_nb_roll3`, `temp_slope_15m`, `temp_step_5m`, `hum_diff_nb`, `volt_mean_5m`, `nb_active_count` (`>= 0`), `x`, `y`.
- **Feature Store Interface:** Exposes single-definition historical point-in-time retrieval and online low-latency retrieval by `moteid`.
- **Drift Evaluation Result:** Structured output containing `drift_detected` (bool), per-feature test statistics/p-values across `DRIFT_MONITOR_COLUMNS` (`temp_mean_5m`, `volt_mean_5m`, `hum_diff_nb`, `temp_diff_nb`), `drifted_features`, and `quality_guard_passed` (bool).
- **Pipeline Failure Alert:** `POST /pipeline-alerts` to the Webhook service using `PipelineAlertPayload` (`alert_id`, `alert_type="pipeline_failure"`, `flow_name`, `task_name`, `run_id`, `interval_start`, `interval_end`, `error_type`, `message`, `occurred_at`).

---

## 3. Functional Requirements & Invariants

### 3.1 Dataset Splitting
- Segments MUST be strictly chronological with zero temporal overlap (`max(train.event_time) < min(canary.event_time)` and `max(canary.event_time) < min(stream.event_time)`).
- Stream segment MUST preserve raw/malformed source lines so ingestion and chaos tests exercise real dirty data.
- Split boundaries and rationale MUST be documented and reproducible from the raw source file.
- Canary labeling criteria MUST be defined jointly with MLOps so canary labels are consistent across evaluation and retrain gating.

### 3.2 Quality Gate
- Must enforce **at least 8 explicit, named rules**, each mapped to a deterministic action: `pass` (`lolos`), `quarantine` (`karantina`), or `drop` (`buang`).
- Mandatory rule coverage:
  1. Valid `moteid` in `1..54` (non-matching -> `drop`).
  2. Valid timezone-aware UTC `event_time` within plausible dataset/replay bounds (invalid -> `drop`).
  3. Deduplication by `event_id` (and/or `(moteid, epoch, event_time)`) so duplicate deliveries are never persisted twice (duplicate -> `drop`).
  4. Physical range for `temperature` (out-of-range -> `quarantine` or `drop`, documented).
  5. Physical range for `humidity` (`0..100%`, out-of-range -> `quarantine` or `drop`).
  6. Physical range for `voltage` (e.g., Mica2Dot operating range; low/abnormal voltage -> `quarantine`).
  7. Physical range for `light` (non-negative, plausible upper bound -> `quarantine`).
  8. Hourly completeness / minimum sample density per sensor per hour (relative to the ~31 s nominal cadence, ~116 expected readings/hour; below threshold -> `quarantine` or flagged per documented policy).
- **Hard Invariant:** Quarantined and dropped rows MUST NEVER enter the clean dataset, feature store, or model training set.
- **Idempotency:** Re-running the Quality Gate over the same `[interval_start, interval_end)` MUST produce identical clean/quarantine partitions without duplicating rows.

### 3.3 Feature Pipeline & Feature Store
- Resample clean readings per `moteid` into UTC 5-minute tumbling windows keyed by `window_start` (`WINDOW_MINUTES = 5`) using `event_time` (never `send_time`).
- Join sensor coordinates `(x, y)` from `mote_locs.txt` for all motes `1..54`.
- **Spatial Neighbor Invariant (`temp_diff_nb`, `hum_diff_nb`, `nb_active_count`):**
  - Primary neighborhood: all *other* active sensors in the same `window_start` within Euclidean distance `<= NEIGHBOR_RADIUS_METERS` (`10.0` m).
  - Fallback: if no active neighbors exist within `10.0` m, select the `FALLBACK_NEIGHBOR_K` (`3`) nearest active sensors in the same `window_start`.
  - Edge case (sensor dropout / C06): if a neighbor stops sending data, exclude it from the active neighbor set without producing `NaN` or spurious spikes for remaining sensors; if zero other sensors are active lab-wide, handle gracefully (e.g., `nb_active_count = 0`, deterministic finite fallback or explicit skip).
- **Temporal Features:** `temp_diff_nb_roll3` (3-window rolling mean of `temp_diff_nb`), `temp_slope_15m` (15-minute temperature trend), `temp_step_5m` (delta from prior 5-minute window), `temp_std_5m` (`>= 0.0`, `0.0` when single sample in window).
- **No-Leakage / Point-in-Time Invariant:** Historical feature retrieval for entity timestamp `t` MUST only return feature rows with `window_start <= t` (never future data).
- **Training-Serving Skew Invariant:** Both offline training and online serving MUST read from the same Feature Store definition; no duplicated feature computation logic.
- **Late Data (C09 Support):** Late-arriving records written to an earlier `event_date`/`event_hour` partition MUST be assigned to their true `event_time` 5-minute window when that interval is processed or backfilled.

### 3.4 Orchestration
- Runs a scheduled DAG per data interval `[interval_start, interval_end)` in order:
  1. Quality Gate
  2. Feature Computation + Feature Store offline write & online materialization
  3. Drift Check
  4. Retrain & Promotion Gate invocation (only when `drift_detected == True` AND `quality_guard_passed == True`)
- **Idempotency:** Every step MUST be safe to retry or backfill for any historical interval without duplicating rows in clean storage, quarantine storage, or the feature store.
- **Error Handling & Notifications:**
  - Distinguish transient errors (retry with backoff) from non-retryable data/contract errors (fail fast).
  - Any terminal task/flow failure MUST emit a `PipelineAlertPayload` to the Webhook `/pipeline-alerts` endpoint.
- **Backfill:** Must support executing an explicit list/range of historical intervals (including a `dry_run` mode that validates intervals without mutating state).

### 3.5 Drift Monitoring
- Compares current interval feature distributions against the active production model's reference distribution across `DRIFT_MONITOR_COLUMNS`.
- Must use a justified statistical test and threshold (e.g., PSI `>= 0.20` and/or two-sample KS test `p < 0.05`).
- **Quality Guard Invariant:** Drift evaluation MUST NOT trigger retraining if data quality fails (e.g., quality pass ratio below threshold or insufficient sample count), preventing corrupt/dropped data from triggering false retrains.
- **C05 Sensitivity:** Sustained global temperature shift across all sensors (e.g., lab AC off) MUST trigger `drift_detected == True` on `temp_mean_5m` even while `temp_diff_nb` remains near zero.

---

## 4. Chaos & Robustness Scenarios (Relevant to This Role)

| ID | Fault Type | Scenario Definition | Required DataOps Behavior |
| :--- | :--- | :--- | :--- |
| **C05** | Global drift (semantic) | Temperature rises across all sensors simultaneously (e.g., lab AC off). | `temp_diff_nb` stays near `0` (lab-wide shift), while Drift Monitor detects distribution shift (`drift_detected == True`, `quality_guard_passed == True`) and triggers retrain + gate. |
| **C06** | Sensor dropout (semantic) | One or more sensors stop sending data. | Feature pipeline excludes silent sensors from neighbor sets, updates `nb_active_count`, falls back to `k=3` nearest active neighbors when `10 m` radius is empty, and emits finite features with no `NaN`. |
| **C08** | Duplicate messages (delivery) | Subset of sensor messages is delivered multiple times. | Quality Gate deduplicates by `event_id` (and/or `(moteid, epoch, event_time)`); zero duplicate rows in `data/clean` and identical 5-minute feature values. |
| **C09** | Late / out-of-order messages (time) | Subset of messages arrives late or shuffled. | Records are placed in their true `event_time` 5-minute window (not `send_time`) when that interval is processed or backfilled. |
| **C11** | Orchestration failure (operational) | A pipeline step is forced to fail mid-run. | Failure triggers `POST /pipeline-alerts` (`PipelineAlertPayload`) to Webhook; retrying the failed interval succeeds idempotently with zero duplicated data. |

---

## 5. Verifiable Acceptance Criteria

| ID | Criterion | Pass Condition |
| :--- | :--- | :--- |
| **AC-D1** | Chronological split integrity | `train`, `canary`, and `stream` have zero overlapping timestamps; `stream` retains raw malformed rows; split artifacts are reproducible and committed for clean-state startup. |
| **AC-D2** | Quality Gate completeness | `>= 8` documented rules execute; invalid/out-of-range/incomplete rows are routed strictly per rule table; 0 quarantined/dropped rows appear in `data/clean`. |
| **AC-D3** | Feature schema & window alignment | 100% of emitted rows validate against `FeatureWindowRow`; all `window_start` values are UTC 5-minute boundaries; zero `NaN`/`±inf` values. |
| **AC-D4** | Neighbor & dropout robustness (C06) | Removing 1+ sensors from a window updates `nb_active_count` accurately, uses 10 m radius with `k=3` fallback, and produces finite `temp_diff_nb` for all active motes. |
| **AC-D5** | Point-in-time & online parity | Historical retrieval at timestamp `t` never leaks `window_start > t`; online retrieval for the latest materialized window matches offline values for the same `(moteid, window_start)`. |
| **AC-D6** | Duplicate resilience (C08) | Re-ingesting or re-running the pipeline on duplicated raw events produces zero duplicate rows in `data/clean` and identical feature values per `(moteid, window_start)`. |
| **AC-D7** | Orchestration failure & retry (C11) | Injecting a failure in a pipeline step sends a valid `PipelineAlertPayload` (HTTP 200) to `/pipeline-alerts`; retrying the same interval succeeds with zero duplicated records. |
| **AC-D8** | Drift detection & quality guard (C05) | Global temperature shift across all motes yields `drift_detected == True` and `quality_guard_passed == True`; corrupt/low-pass-ratio batch yields `quality_guard_passed == False` and suppresses retrain trigger. |
| **AC-D9** | Documentation & deliverables | ADRs `ADR-04` (Quality Gate), `ADR-05` (Feature Pipeline & Store), `ADR-06` (Orchestration), and `ADR-07` (Drift Monitoring) each document choice, alternatives, rationale, and consequences; report covers data split rationale and baseline + C08/C11 test techniques, criteria, and results; automated tests pass. |
