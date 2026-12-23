from datetime import datetime, timezone
from pathlib import Path
from fastapi.testclient import TestClient
import pytest
from pydantic import ValidationError
from labsense.contracts import (
    ChaosScenario,
    DeviatingFeature,
    FaultAlertPayload,
    FeatureWindowRow,
    PipelineAlertPayload,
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
