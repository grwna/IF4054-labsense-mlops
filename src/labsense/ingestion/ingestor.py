import argparse
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any, Protocol
import uuid
from prometheus_client import Counter, Histogram, start_http_server
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import ValidationError
from labsense.contracts import (
    DLQ_STORAGE_ROOT,
    RAW_STORAGE_ROOT,
    SENSOR_DLQ_TOPIC,
    SENSOR_RAW_TOPIC,
    DLQEnvelope,
    SensorReadingContract,
)
from labsense.ingestion.chaos import ensure_utc
from labsense.ingestion.streamer import (
    DEFAULT_PARTITIONS,
    BrokerProducerPort,
    RedpandaProducer,
    ensure_topic_exists,
)

logger = logging.getLogger(__name__)

DLQ_PARTITIONS = 1
DLQ_FLUSH_TIMEOUT_SECONDS = 5.0
POLL_TIMEOUT_SECONDS = 0.5

RAW_PARQUET_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("event_time", pa.timestamp("us", tz="UTC")),
        ("send_time", pa.timestamp("us", tz="UTC")),
        ("epoch", pa.int64()),
        ("moteid", pa.int64()),
        ("temperature", pa.float64()),
        ("humidity", pa.float64()),
        ("light", pa.float64()),
        ("voltage", pa.float64()),
    ]
)

INGEST_VALID_TOTAL = Counter(
    "labsense_ingest_valid_total",
    "Total valid sensor readings ingested into the raw Parquet lake",
)
INGEST_DLQ_TOTAL = Counter(
    "labsense_ingest_dlq_total",
    "Total invalid sensor messages routed to the dead-letter queue",
    labelnames=("reason",),
)
INGEST_BATCH_LATENCY = Histogram(
    "labsense_ingest_batch_latency_seconds",
    "Micro-batch flush and synchronous offset commit latency in seconds",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

__all__ = [
    "BrokerConsumerPort",
    "BrokerMessage",
    "INGEST_BATCH_LATENCY",
    "INGEST_DLQ_TOTAL",
    "INGEST_VALID_TOTAL",
    "IngestorConfig",
    "RAW_PARQUET_SCHEMA",
    "RedpandaConsumer",
    "main",
    "run_ingestor",
    "validate_raw_message",
]


@dataclass(frozen=True)
class BrokerMessage:
    raw_value: bytes | None
    topic: str
    partition: int
    offset: int


class BrokerConsumerPort(Protocol):
    def poll(self, timeout_seconds: float) -> BrokerMessage | None: ...
    def commit_sync(self) -> None: ...
    def close(self) -> None: ...


@dataclass(frozen=True)
class IngestorConfig:
    raw_dir: Path = Path(RAW_STORAGE_ROOT)
    dlq_dir: Path = Path(DLQ_STORAGE_ROOT)
    bootstrap_servers: str = "localhost:19092"
    source_topic: str = SENSOR_RAW_TOPIC
    dlq_topic: str = SENSOR_DLQ_TOPIC
    group_id: str = "labsense-ingestor"
    max_batch_records: int = 500
    max_batch_age_seconds: float = 2.0
    metrics_port: int | None = 8001
    max_messages: int | None = None


@dataclass
class _MicroBatch:
    valid: list[SensorReadingContract] = field(default_factory=list)
    dlq: list[DLQEnvelope] = field(default_factory=list)
    started_at: float | None = None

    @property
    def count(self) -> int:
        return len(self.valid) + len(self.dlq)

    def add(self, parsed: SensorReadingContract | DLQEnvelope, received_at: float) -> None:
        if self.started_at is None:
            self.started_at = received_at
        if isinstance(parsed, SensorReadingContract):
            self.valid.append(parsed)
        else:
            self.dlq.append(parsed)

    def should_flush(self, max_records: int, max_age_seconds: float, now: float) -> bool:
        if self.count == 0:
            return False
        return self.count >= max_records or (self.started_at is not None and (now - self.started_at) >= max_age_seconds)

    def clear(self) -> None:
        self.valid.clear()
        self.dlq.clear()
        self.started_at = None


class RedpandaConsumer:
    def __init__(
        self, bootstrap_servers: str, topic: str, group_id: str, num_partitions: int = DEFAULT_PARTITIONS
    ) -> None:
        from confluent_kafka import Consumer, KafkaError, KafkaException

        ensure_topic_exists(bootstrap_servers, topic, num_partitions)
        self._eof_code = KafkaError._PARTITION_EOF
        self._kafka_exc = KafkaException
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self._consumer.subscribe([topic])

    def poll(self, timeout_seconds: float) -> BrokerMessage | None:
        msg = self._consumer.poll(timeout_seconds)
        if msg is None:
            return None
        err = msg.error()
        if err is not None:
            if err.code() == self._eof_code:
                return None
            raise self._kafka_exc(err)
        topic, partition, offset = msg.topic(), msg.partition(), msg.offset()
        if topic is None or partition is None or offset is None:
            return None
        return BrokerMessage(msg.value(), topic, partition, offset)

    def commit_sync(self) -> None:
        offsets = self._consumer.commit(asynchronous=False)
        for tp in offsets or ():
            if tp.error is not None:
                raise self._kafka_exc(tp.error)

    def close(self) -> None:
        self._consumer.close()


def validate_raw_message(raw_payload: str) -> SensorReadingContract:
    return SensorReadingContract.model_validate_json(raw_payload)


def _make_dlq(
    message: BrokerMessage, ingest_time: datetime, raw_payload: str, detail: tuple[str, list[dict[str, Any]]]
) -> DLQEnvelope:
    reason, errors = detail
    return DLQEnvelope(
        raw_payload=raw_payload,
        reason=reason,
        errors=errors,
        topic=message.topic,
        partition=message.partition,
        offset=message.offset,
        ingest_time=ingest_time,
    )


def _parse_message(message: BrokerMessage, ingest_time: datetime) -> SensorReadingContract | DLQEnvelope:
    if message.raw_value is None:
        return _make_dlq(
            message, ingest_time, "", ("empty_payload", [{"type": "empty_payload", "msg": "Message value is null"}])
        )
    try:
        raw_payload = message.raw_value.decode("utf-8")
    except UnicodeDecodeError as exc:
        decoded = message.raw_value.decode("utf-8", errors="replace")
        return _make_dlq(
            message, ingest_time, decoded, ("decode_error", [{"type": "unicode_decode_error", "msg": str(exc)}])
        )
    try:
        return validate_raw_message(raw_payload)
    except ValidationError as exc:
        errors: list[dict[str, Any]] = json.loads(exc.json(include_url=False))
        reason = str(errors[0]["type"]) if errors else "validation_error"
        return _make_dlq(message, ingest_time, raw_payload, (reason, errors))


def _reading_to_row(event_id: str, reading: SensorReadingContract) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_time": ensure_utc(reading.event_time),
        "send_time": ensure_utc(reading.send_time),
        "epoch": reading.epoch,
        "moteid": reading.moteid,
        "temperature": reading.temperature,
        "humidity": reading.humidity,
        "light": reading.light,
        "voltage": reading.voltage,
    }


def _write_atomic_parquet(partition_dir: Path, rows: list[dict[str, object]]) -> None:
    partition_dir.mkdir(parents=True, exist_ok=True)
    batch_name = f"batch_{uuid.uuid4().hex}.parquet"
    tmp_path = partition_dir / f".{batch_name}.tmp"
    final_path = partition_dir / batch_name
    table = pa.Table.from_pylist(rows, schema=RAW_PARQUET_SCHEMA)
    try:
        pq.write_table(table, tmp_path, compression="zstd")
        os.replace(tmp_path, final_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _write_parquet_partitions(raw_dir: Path, readings: list[SensorReadingContract]) -> None:
    deduped: dict[str, SensorReadingContract] = {}
    for reading in readings:
        deduped.setdefault(reading.resolved_event_id(), reading)
    partitions: dict[tuple[str, str], list[dict[str, object]]] = {}
    for event_id, reading in deduped.items():
        event_utc = ensure_utc(reading.event_time)
        key = (event_utc.strftime("%Y-%m-%d"), event_utc.strftime("%H"))
        partitions.setdefault(key, []).append(_reading_to_row(event_id, reading))
    for (event_date, event_hour), rows in partitions.items():
        _write_atomic_parquet(raw_dir / f"event_date={event_date}" / f"event_hour={event_hour}", rows)


def _write_dlq_envelopes(
    dlq_dir: Path, dlq_topic: str, dlq_producer: BrokerProducerPort, envelopes: list[DLQEnvelope]
) -> None:
    serialized = [
        (f"{env.partition}:{env.offset}", env.ingest_time.strftime("%Y-%m-%d"), env.model_dump_json())
        for env in envelopes
    ]
    for key, _, payload in serialized:
        dlq_producer.publish(dlq_topic, key, payload)
    dlq_producer.flush(DLQ_FLUSH_TIMEOUT_SECONDS)
    by_day: dict[str, list[str]] = {}
    for _, day, payload in serialized:
        by_day.setdefault(day, []).append(payload)
    dlq_dir.mkdir(parents=True, exist_ok=True)
    for day, lines in by_day.items():
        with (dlq_dir / f"dlq_{day}.jsonl").open("a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
            handle.flush()


def _flush_batch(
    config: IngestorConfig, batch: _MicroBatch, consumer: BrokerConsumerPort, dlq_producer: BrokerProducerPort
) -> None:
    started = time.perf_counter()
    if batch.dlq:
        _write_dlq_envelopes(config.dlq_dir, config.dlq_topic, dlq_producer, batch.dlq)
    if batch.valid:
        _write_parquet_partitions(config.raw_dir, batch.valid)
    consumer.commit_sync()
    if batch.valid:
        INGEST_VALID_TOTAL.inc(len(batch.valid))
    for envelope in batch.dlq:
        INGEST_DLQ_TOTAL.labels(reason=envelope.reason).inc()
    INGEST_BATCH_LATENCY.observe(time.perf_counter() - started)
    batch.clear()


def _validate_config(config: IngestorConfig) -> None:
    if config.max_batch_records <= 0:
        raise ValueError("max_batch_records must be positive")
    if config.max_batch_age_seconds <= 0.0:
        raise ValueError("max_batch_age_seconds must be positive")
    if config.max_messages is not None and config.max_messages < 0:
        raise ValueError("max_messages must be non-negative")
    if config.metrics_port is not None and not (0 < config.metrics_port <= 65535):
        raise ValueError("metrics_port must be between 1 and 65535")


def _consume_loop(
    config: IngestorConfig,
    consumer: BrokerConsumerPort,
    dlq_producer: BrokerProducerPort,
    clock_fn: Callable[[], float],
) -> None:
    batch = _MicroBatch()
    processed = 0
    try:
        while config.max_messages is None or processed < config.max_messages:
            message = consumer.poll(POLL_TIMEOUT_SECONDS)
            now = clock_fn()
            if message is not None:
                batch.add(_parse_message(message, datetime.now(timezone.utc)), now)
                processed += 1
            if batch.should_flush(config.max_batch_records, config.max_batch_age_seconds, now):
                _flush_batch(config, batch, consumer, dlq_producer)
    except KeyboardInterrupt:
        logger.info("Ingestor interrupted; flushing buffered batch.")
    if batch.count:
        _flush_batch(config, batch, consumer, dlq_producer)


def run_ingestor(
    config: IngestorConfig,
    consumer: BrokerConsumerPort | None = None,
    dlq_producer: BrokerProducerPort | None = None,
    clock_fn: Callable[[], float] = time.monotonic,
) -> None:
    _validate_config(config)
    if config.metrics_port is not None:
        start_http_server(config.metrics_port)
        logger.info("Serving ingestor Prometheus metrics on port %d", config.metrics_port)
    active_dlq_producer = dlq_producer or RedpandaProducer(config.bootstrap_servers, config.dlq_topic, DLQ_PARTITIONS)
    active_consumer = consumer or RedpandaConsumer(config.bootstrap_servers, config.source_topic, config.group_id)
    try:
        _consume_loop(config, active_consumer, active_dlq_producer, clock_fn)
    finally:
        active_consumer.close()


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="labsense-ingestor")
    parser.add_argument("--raw-dir", type=Path, default=Path(os.getenv("INGESTOR_RAW_DIR", RAW_STORAGE_ROOT)))
    parser.add_argument("--dlq-dir", type=Path, default=Path(os.getenv("INGESTOR_DLQ_DIR", DLQ_STORAGE_ROOT)))
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"))
    parser.add_argument("--source-topic", default=os.getenv("INGESTOR_SOURCE_TOPIC", SENSOR_RAW_TOPIC))
    parser.add_argument("--dlq-topic", default=os.getenv("INGESTOR_DLQ_TOPIC", SENSOR_DLQ_TOPIC))
    parser.add_argument("--group-id", default=os.getenv("INGESTOR_GROUP_ID", "labsense-ingestor"))
    parser.add_argument("--max-batch-records", type=int, default=int(os.getenv("INGESTOR_MAX_BATCH_RECORDS", "500")))
    parser.add_argument(
        "--max-batch-age", type=float, default=float(os.getenv("INGESTOR_MAX_BATCH_AGE_SECONDS", "2.0"))
    )
    parser.add_argument("--metrics-port", type=int, default=int(os.getenv("INGESTOR_METRICS_PORT", "8001")))
    max_msg_env = os.getenv("INGESTOR_MAX_MESSAGES")
    parser.add_argument("--max-messages", type=int, default=int(max_msg_env) if max_msg_env else None)
    return parser


def _config_from_args(args: argparse.Namespace) -> IngestorConfig:
    return IngestorConfig(
        raw_dir=args.raw_dir,
        dlq_dir=args.dlq_dir,
        bootstrap_servers=args.bootstrap_servers,
        source_topic=args.source_topic,
        dlq_topic=args.dlq_topic,
        group_id=args.group_id,
        max_batch_records=args.max_batch_records,
        max_batch_age_seconds=args.max_batch_age,
        metrics_port=args.metrics_port or None,
        max_messages=args.max_messages,
    )


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    config = _config_from_args(_build_arg_parser().parse_args(argv))

    def _stop(_signum: int, _frame: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _stop)
    run_ingestor(config)


if __name__ == "__main__":
    main()
