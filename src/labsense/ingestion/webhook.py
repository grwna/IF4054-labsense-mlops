from fastapi import FastAPI
from labsense.contracts import FaultAlertPayload, PipelineAlertPayload

app = FastAPI(title="LabSense Webhook Receiver", version="0.1.0")

fault_alerts: list[FaultAlertPayload] = []
pipeline_alerts: list[PipelineAlertPayload] = []


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/alerts")
def receive_fault_alert(payload: FaultAlertPayload) -> dict[str, str]:
    fault_alerts.append(payload)
    return {"status": "received", "alert_id": payload.alert_id}


@app.get("/alerts")
def list_fault_alerts() -> list[FaultAlertPayload]:
    return fault_alerts


@app.post("/pipeline-alerts")
def receive_pipeline_alert(payload: PipelineAlertPayload) -> dict[str, str]:
    pipeline_alerts.append(payload)
    return {"status": "received", "alert_id": payload.alert_id}


@app.get("/pipeline-alerts")
def list_pipeline_alerts() -> list[PipelineAlertPayload]:
    return pipeline_alerts
