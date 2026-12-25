from datetime import datetime, timedelta, timezone
from pathlib import Path
from fastapi.testclient import TestClient
import pytest
from pydantic import ValidationError
from labsense.contracts import (
    CLEAN_STORAGE_ROOT,
    DLQ_STORAGE_ROOT,
    DRIFT_MONITOR_COLUMNS,
    MODEL_FEATURE_COLUMNS,
    QUARANTINE_STORAGE_ROOT,
    RAW_STORAGE_ROOT,
    SENSOR_DLQ_TOPIC,
    SENSOR_RAW_TOPIC,
    ChaosScenario,
    DeviatingFeature,
    DriftDistribution,
    DriftReferenceManifest,
    FaultAlertPayload,
    FeatureWindowRow,
    PipelineAlertPayload,
    PredictRequest,
    SensorLocation,
    SensorReadingContract,
    build_event_id,
)
from labsense.ingestion.streamer import load_scenario
from labsense.ingestion.webhook import app as webhook_app
from labsense.mlops.serving import app as serving_app


def test_sensor_reading_contract_valid_and_deterministic_id() -> None:
    ts = datetime(2004, 3, 1, 12, 0, 0, tzinfo=timezone.utc)
    reading = SensorReadingContract(
        event_time=ts,
        send_time=ts,
        epoch=100,
        moteid=17,
        temperature=21.5,
        humidity=38.2,
        light=45.0,
        voltage=2.68,
    )
    assert reading.resolved_event_id() == build_event_id(17, 100, ts)


def test_sensor_reading_contract_rejects_bad_mote_and_nan() -> None:
    ts = datetime(2004, 3, 1, 12, 0, 0, tzinfo=timezone.utc)
    with pytest.raises(ValidationError):
        SensorReadingContract(
            event_time=ts,
            send_time=ts,
            epoch=1,
            moteid=99,
            temperature=21.5,
            humidity=38.2,
            light=45.0,
            voltage=2.68,
        )
    with pytest.raises(ValidationError):
        SensorReadingContract(
            event_time=ts,
            send_time=ts,
            epoch=1,
            moteid=1,
            temperature=float("nan"),
            humidity=38.2,
            light=45.0,
            voltage=2.68,
        )


def test_feature_window_row_schema() -> None:
    row = FeatureWindowRow(
        moteid=1,
        window_start=datetime(2004, 3, 1, 12, 0, 0, tzinfo=timezone.utc),
        temp_mean_5m=21.4,
        temp_std_5m=0.12,
        temp_diff_nb=0.25,
        temp_diff_nb_roll3=0.18,
        temp_slope_15m=0.05,
        temp_step_5m=0.02,
        hum_diff_nb=-0.4,
        volt_mean_5m=2.68,
        nb_active_count=6,
        x=21.5,
        y=23.0,
    )
    assert row.moteid == 1


def test_active_scenario_yaml_loads() -> None:
    scenario_path = Path(__file__).resolve().parent.parent / "scenarios" / "active.yaml"
    scenario = load_scenario(scenario_path)
    assert isinstance(scenario, ChaosScenario)
    assert scenario.enabled is False


def test_serving_stub_endpoints() -> None:
    client = TestClient(serving_app)
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    pred = client.post(
        "/predict",
        json={"moteid": 17, "window_start": "2004-03-18T14:20:00Z"},
    )
    assert pred.status_code == 200
    body = pred.json()
    assert body["moteid"] == 17
    assert body["is_fault"] is False
    assert 0.0 <= body["fault_score"] <= 1.0

    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "labsense_predictions_total" in metrics.text


def test_webhook_stub_endpoints() -> None:
    client = TestClient(webhook_app)
    fault_payload = FaultAlertPayload(
        alert_id="a-1",
        moteid=17,
        lokasi=SensorLocation(x=1.5, y=8.0),
        waktu=datetime(2004, 3, 18, 14, 20, 0, tzinfo=timezone.utc),
        fitur_menyimpang=[DeviatingFeature(feature="temp_diff_nb", value=6.4, baseline_mean=0.05)],
        fault_score=0.96,
        model_version="stub-v0",
        consecutive_windows=2,
    )
    res1 = client.post("/alerts", json=fault_payload.model_dump(mode="json"))
    assert res1.status_code == 200

    pipe_payload = PipelineAlertPayload(
        alert_id="p-1",
        flow_name="labsense-loop",
        task_name="feature_build",
        run_id="run-1",
        interval_start=datetime(2004, 3, 18, 14, 0, 0, tzinfo=timezone.utc),
        interval_end=datetime(2004, 3, 18, 14, 30, 0, tzinfo=timezone.utc),
        error_type="RuntimeError",
        message="injected failure",
        occurred_at=datetime(2004, 3, 18, 14, 31, 0, tzinfo=timezone.utc),
    )
    res2 = client.post("/pipeline-alerts", json=pipe_payload.model_dump(mode="json"))
    assert res2.status_code == 200


def test_shared_topic_and_storage_constants() -> None:
    assert SENSOR_RAW_TOPIC == "sensor-raw"
    assert SENSOR_DLQ_TOPIC == "sensor-dlq"
    assert RAW_STORAGE_ROOT == "data/raw"
    assert DLQ_STORAGE_ROOT == "data/dlq"
    assert QUARANTINE_STORAGE_ROOT == "data/quarantine"
    assert CLEAN_STORAGE_ROOT == "data/clean"


def test_window_start_five_minute_boundary_validation() -> None:
    bad_minute = datetime(2004, 3, 1, 12, 3, 0, tzinfo=timezone.utc)
    bad_second = datetime(2004, 3, 1, 12, 5, 1, tzinfo=timezone.utc)
    with pytest.raises(ValidationError):
        FeatureWindowRow(
            moteid=1,
            window_start=bad_minute,
            temp_mean_5m=21.4,
            temp_std_5m=0.12,
            temp_diff_nb=0.25,
            temp_diff_nb_roll3=0.18,
            temp_slope_15m=0.05,
            temp_step_5m=0.02,
            hum_diff_nb=-0.4,
            volt_mean_5m=2.68,
            nb_active_count=6,
            x=21.5,
            y=23.0,
        )
    with pytest.raises(ValidationError):
        PredictRequest(moteid=17, window_start=bad_second)


def test_drift_reference_manifest_validation() -> None:
    manifest = DriftReferenceManifest(
        model_version="1",
        created_at=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        reference_uri="s3://labsense/references/v1.parquet",
        distributions={
            "temp_diff_nb": DriftDistribution(
                mean=0.05,
                std=0.4,
                bin_edges=[-1.0, 0.0, 1.0],
                bin_proportions=[0.5, 0.5],
                sample_count=100,
            ),
            "hum_diff_nb": DriftDistribution(),
        },
    )
    assert manifest.schema_version == 1
    assert manifest.model_name == "labsense-fault-detector"
    assert manifest.feature_columns == list(MODEL_FEATURE_COLUMNS)
    assert manifest.monitor_columns == list(DRIFT_MONITOR_COLUMNS)
    with pytest.raises(ValidationError):
        DriftReferenceManifest(
            model_version="",
            created_at=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        )


def test_contracts_reject_naive_datetimes_and_normalize_to_utc_z() -> None:
    naive = datetime(2004, 3, 1, 12, 0, 0)
    wib = timezone(timedelta(hours=7))
    aware_wib = datetime(2004, 3, 1, 19, 20, 0, tzinfo=wib)

    with pytest.raises(ValidationError):
        SensorReadingContract(
            event_time=naive,
            send_time=datetime(2004, 3, 1, 12, 0, 0, tzinfo=timezone.utc),
            epoch=1,
            moteid=1,
            temperature=21.5,
            humidity=38.2,
            light=45.0,
            voltage=2.68,
        )
    with pytest.raises(ValidationError):
        PredictRequest(moteid=1, window_start=naive)
    with pytest.raises(ValidationError):
        ChaosScenario(start_event_time=naive)
    with pytest.raises(ValidationError):
        DriftReferenceManifest(model_version="1", created_at=naive)

    reading = SensorReadingContract(
        event_time=aware_wib,
        send_time=aware_wib,
        epoch=1,
        moteid=1,
        temperature=21.5,
        humidity=38.2,
        light=45.0,
        voltage=2.68,
    )
    assert reading.event_time == datetime(2004, 3, 1, 12, 20, 0, tzinfo=timezone.utc)
    dumped = reading.model_dump(mode="json")
    assert dumped["event_time"] == "2004-03-01T12:20:00Z"

    req = PredictRequest(moteid=1, window_start=aware_wib)
    assert req.window_start == datetime(2004, 3, 1, 12, 20, 0, tzinfo=timezone.utc)
    assert req.model_dump(mode="json")["window_start"] == "2004-03-01T12:20:00Z"


def test_sensor_reading_contract_rejects_inf_and_null() -> None:
    ts = datetime(2004, 3, 1, 12, 0, 0, tzinfo=timezone.utc)
    for bad_val in (float("inf"), float("-inf"), None):
        with pytest.raises(ValidationError):
            SensorReadingContract.model_validate(
                {
                    "event_time": ts,
                    "send_time": ts,
                    "epoch": 1,
                    "moteid": 1,
                    "temperature": bad_val,
                    "humidity": 38.2,
                    "light": 45.0,
                    "voltage": 2.68,
                }
            )
