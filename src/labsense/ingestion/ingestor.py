from pathlib import Path
from labsense.contracts import DLQEnvelope, SensorReadingContract


def validate_raw_message(raw_payload: str) -> SensorReadingContract:
    return SensorReadingContract.model_validate_json(raw_payload)


def run_ingestor(
    raw_dir: Path,
    dlq_dir: Path,
    bootstrap_servers: str = "localhost:19092",
    source_topic: str = "sensor-raw",
    dlq_topic: str = "sensor-dlq",
    group_id: str = "labsense-ingestor",
) -> None:
    _ = (raw_dir, dlq_dir, bootstrap_servers, source_topic, dlq_topic, group_id, DLQEnvelope)
    raise NotImplementedError
