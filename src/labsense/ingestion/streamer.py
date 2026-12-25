import argparse
from collections.abc import Callable, Generator, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
from itertools import chain, islice
import json
import logging
import os
from pathlib import Path
import random
import signal
import time
from typing import Protocol, TextIO
from pydantic import ValidationError
from labsense.contracts import SENSOR_RAW_TOPIC, SensorReadingContract
from labsense.ingestion.chaos import (
    MALFORMED_KEY,
    ChaosBatch,
    ChaosInjector,
    ensure_utc,
    format_utc_iso,
    load_scenario,
)

logger = logging.getLogger(__name__)

DEFAULT_PARTITIONS = 6
MAX_SLEEP_SECONDS = 5.0
MIN_SPEC_SPEED_FACTOR = 60.0
TOPIC_INIT_ATTEMPTS = 5
TOPIC_INIT_RETRY_SECONDS = 1.0
PRODUCE_RETRY_ATTEMPTS = 5
TXT_FIELDS = ("epoch", "moteid", "temperature", "humidity", "light", "voltage")

__all__ = [
    "BrokerProducerPort",
    "ChaosInjector",
    "MALFORMED_KEY",
    "RedpandaProducer",
    "StreamerConfig",
    "ensure_topic_exists",
    "load_lines",
    "load_scenario",
    "main",
    "parse_line",
    "run_streamer",
]


class BrokerProducerPort(Protocol):
    def publish(self, topic: str, key: str, payload: str) -> None: ...

    def flush(self, timeout_seconds: float = 10.0) -> None: ...


@dataclass(frozen=True)
class StreamerConfig:
    dataset_path: Path
    scenario_path: Path = Path("scenarios/active.yaml")
    truth_log_path: Path = Path("runs/truth_log.jsonl")
    session_path: Path = Path("runs/streamer_session.json")
    bootstrap_servers: str = "localhost:19092"
    topic: str = SENSOR_RAW_TOPIC
    speed_factor: float = 60.0
    seed: int | None = None
    max_events: int | None = None
    num_partitions: int = DEFAULT_PARTITIONS
    poll_interval_seconds: float = 1.0
    max_sleep_seconds: float = MAX_SLEEP_SECONDS


def ensure_topic_exists(
    bootstrap_servers: str,
    topic: str,
    num_partitions: int = DEFAULT_PARTITIONS,
    max_attempts: int = TOPIC_INIT_ATTEMPTS,
) -> None:
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    attempts = max(1, max_attempts)
    for attempt in range(1, attempts + 1):
        try:
            for name, future in admin.create_topics(
                [NewTopic(topic, num_partitions=num_partitions, replication_factor=1)]
            ).items():
                future.result(timeout=10.0)
                logger.info("Created broker topic %s (%d partitions)", name, num_partitions)
            return
        except KafkaException as exc:
            if exc.args and exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                return
            if attempt == attempts:
                raise
            logger.warning("Topic init failed for %s (attempt %d/%d): %s", topic, attempt, attempts, exc)
            time.sleep(TOPIC_INIT_RETRY_SECONDS * attempt)


class RedpandaProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str | None = None,
        num_partitions: int = DEFAULT_PARTITIONS,
    ) -> None:
        from confluent_kafka import Producer

        if topic is not None:
            ensure_topic_exists(bootstrap_servers, topic, num_partitions)
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 10,
            }
        )
        self.delivery_errors = 0

    def publish(self, topic: str, key: str, payload: str) -> None:
        encoded_key = key.encode("utf-8")
        encoded_payload = payload.encode("utf-8")
        self._producer.poll(0)
        for attempt in range(PRODUCE_RETRY_ATTEMPTS):
            try:
                self._producer.produce(
                    topic=topic,
                    key=encoded_key,
                    value=encoded_payload,
                    on_delivery=self._on_delivery,
                )
                return
            except BufferError:
                if attempt == PRODUCE_RETRY_ATTEMPTS - 1:
                    raise
                self._producer.poll(0.5)

    def flush(self, timeout_seconds: float = 10.0) -> None:
        remaining = self._producer.flush(timeout_seconds)
        if remaining > 0:
            logger.warning("Producer flush left %d undelivered messages", remaining)

    def _on_delivery(self, err: object, msg: object) -> None:
        if err is not None:
            self.delivery_errors += 1
            logger.error("Broker delivery failed for %s: %s", msg, err)


class _EventPacer:
    def __init__(
        self,
        max_sleep_seconds: float,
        sleep_fn: Callable[[float], None],
        clock_fn: Callable[[], float] | None,
    ) -> None:
        self._max_sleep = max_sleep_seconds
        self._sleep_fn = sleep_fn
        self._clock_fn = clock_fn
        self._next_wall: float | None = None

    def wait(self, prev_ts: datetime | None, curr_ts: datetime | None, effective_speed: float) -> None:
        if prev_ts is None or curr_ts is None:
            return
        raw_delay = max(0.0, (curr_ts - prev_ts).total_seconds()) / effective_speed
        capped = raw_delay > self._max_sleep
        target_sleep = min(raw_delay, self._max_sleep)
        if target_sleep <= 0.0:
            return
        if self._clock_fn is None:
            self._sleep_fn(target_sleep)
            return
        now = self._clock_fn()
        if self._next_wall is None or capped or (now - self._next_wall) > self._max_sleep:
            self._next_wall = now + target_sleep
        else:
            self._next_wall += target_sleep
        remaining = self._next_wall - now
        if remaining > 0.0:
            self._sleep_fn(remaining)


def _is_jsonl_path(dataset_path: Path) -> bool:
    return ".jsonl" in (suffix.lower() for suffix in dataset_path.suffixes)


def _open_dataset_text(dataset_path: Path) -> TextIO:
    if dataset_path.suffix.lower() == ".gz":
        return gzip.open(dataset_path, "rt", encoding="utf-8", errors="replace")
    return dataset_path.open("r", encoding="utf-8", errors="replace")


def _iter_non_empty_lines(handle: TextIO) -> Iterator[str]:
    for line in handle:
        stripped = line.strip()
        if stripped:
            yield stripped


def _parse_iso_utc(raw_timestamp: str) -> datetime | None:
    try:
        return ensure_utc(datetime.fromisoformat(raw_timestamp))
    except ValueError:
        return None


def _extract_sort_ts(raw_line: str, is_jsonl: bool) -> float | None:
    if not is_jsonl:
        parts = raw_line.split(None, 2)
        parsed_ts = _parse_iso_utc(f"{parts[0]}T{parts[1]}") if len(parts) >= 2 else None
        return parsed_ts.timestamp() if parsed_ts else None
    try:
        parsed = json.loads(raw_line)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    if isinstance(parsed.get("event_time"), str):
        parsed_ts = _parse_iso_utc(parsed["event_time"])
        if parsed_ts is not None:
            return parsed_ts.timestamp()
    if isinstance(parsed.get("raw_line"), str):
        return _extract_sort_ts(parsed["raw_line"], False)
    return None


def _scan_sorted_count(dataset_path: Path, is_jsonl: bool) -> int | None:
    count = 0
    last_ts: float | None = None
    with _open_dataset_text(dataset_path) as handle:
        for line in _iter_non_empty_lines(handle):
            ts = _extract_sort_ts(line, is_jsonl)
            if ts is not None:
                if last_ts is not None and ts < last_ts:
                    return None
                last_ts = ts
            count += 1
    return count


def load_lines(dataset_path: Path) -> list[str]:
    is_jsonl = _is_jsonl_path(dataset_path)
    with _open_dataset_text(dataset_path) as handle:
        timed = [(_extract_sort_ts(line, is_jsonl), line) for line in _iter_non_empty_lines(handle)]
    if not timed:
        raise ValueError(f"Dataset contains no records: {dataset_path}")
    timed.sort(key=lambda pair: (pair[0] is None, pair[0] or 0.0))
    return [line for _, line in timed]


def _choose_start_index(record_count: int, seed: int) -> int:
    if record_count <= 1:
        return 0
    upper = max(1, record_count - max(1, record_count // 5))
    return random.Random(seed).randrange(0, upper)


@contextmanager
def _open_chronological_slice(
    dataset_path: Path, is_jsonl: bool, seed: int, max_events: int | None
) -> Generator[tuple[int, str, Iterator[str]], None, None]:
    sorted_count = _scan_sorted_count(dataset_path, is_jsonl)
    if sorted_count is None:
        ordered = load_lines(dataset_path)
        start_index = _choose_start_index(len(ordered), seed)
        selected = ordered[start_index:] if max_events is None else ordered[start_index : start_index + max_events]
        yield start_index, ordered[start_index], iter(selected)
        return
    if sorted_count == 0:
        raise ValueError(f"Dataset contains no records: {dataset_path}")
    start_index = _choose_start_index(sorted_count, seed)
    with _open_dataset_text(dataset_path) as handle:
        sliced = islice(_iter_non_empty_lines(handle), start_index, None)
        first_line = next(sliced)
        stream = (
            iter(())
            if max_events == 0
            else chain((first_line,), sliced if max_events is None else islice(sliced, max_events - 1))
        )
        yield start_index, first_line, stream


def _parse_jsonl_line(
    raw_line: str,
    send_time: datetime,
) -> tuple[SensorReadingContract | None, datetime | None, str]:
    try:
        parsed = json.loads(raw_line)
    except json.JSONDecodeError:
        return None, None, raw_line
    if not isinstance(parsed, dict):
        return None, None, raw_line
    try:
        reading = SensorReadingContract.model_validate({**parsed, "send_time": send_time})
        event_utc = ensure_utc(reading.event_time)
        if reading.event_time.tzinfo is None:
            reading = reading.model_copy(update={"event_time": event_utc})
        return reading, event_utc, ""
    except ValidationError:
        ts = _extract_sort_ts(raw_line, True)
        fallback_ts = datetime.fromtimestamp(ts, tz=timezone.utc) if ts is not None else None
        return None, fallback_ts, raw_line


def _parse_text_line(
    raw_line: str,
    send_time: datetime,
) -> tuple[SensorReadingContract | None, datetime | None, str]:
    parts = raw_line.split()
    event_time = _parse_iso_utc(f"{parts[0]}T{parts[1]}") if len(parts) >= 2 else None
    malformed_json = json.dumps({"raw_line": raw_line})
    if len(parts) != 8 or event_time is None:
        return None, event_time, malformed_json
    try:
        fields = {"event_time": event_time, "send_time": send_time, **dict(zip(TXT_FIELDS, parts[2:8], strict=True))}
        reading = SensorReadingContract.model_validate(fields)
        return reading, ensure_utc(reading.event_time), ""
    except ValidationError:
        return None, event_time, malformed_json


def parse_line(
    raw_line: str,
    is_jsonl: bool,
    send_time: datetime,
) -> tuple[SensorReadingContract | None, datetime | None, str]:
    if is_jsonl:
        return _parse_jsonl_line(raw_line, send_time)
    return _parse_text_line(raw_line, send_time)


def _validate_config(config: StreamerConfig) -> None:
    if config.speed_factor <= 0.0:
        raise ValueError("speed_factor must be positive")
    if config.max_events is not None and config.max_events < 0:
        raise ValueError("max_events must be non-negative")
    if config.max_sleep_seconds < 0.0:
        raise ValueError("max_sleep_seconds must be non-negative")
    if config.speed_factor < MIN_SPEC_SPEED_FACTOR:
        logger.warning("speed_factor %.2f is below %.1fx minimum", config.speed_factor, MIN_SPEC_SPEED_FACTOR)


def _write_session_metadata(
    config: StreamerConfig,
    seed: int,
    start_index: int,
    start_ts: datetime | None,
) -> None:
    config.session_path.parent.mkdir(parents=True, exist_ok=True)
    metadata = {
        "seed": seed,
        "start_event_time": format_utc_iso(start_ts) if start_ts is not None else None,
        "start_index": start_index,
        "speed_factor": config.speed_factor,
        "dataset": str(config.dataset_path),
    }
    config.session_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")


def _emit_batch(
    publisher: BrokerProducerPort,
    topic: str,
    truth_fh: TextIO,
    batch: ChaosBatch,
) -> None:
    messages, entries = batch
    for key, payload in messages:
        publisher.publish(topic, key, payload)
    for entry in entries:
        truth_fh.write(entry.model_dump_json() + "\n")
    if entries:
        truth_fh.flush()


def _stream_lines(
    config: StreamerConfig, lines: Iterator[str], publisher: BrokerProducerPort, pacer: _EventPacer
) -> None:
    is_jsonl = _is_jsonl_path(config.dataset_path)
    chaos = ChaosInjector(config.scenario_path, config.poll_interval_seconds)
    prev_ts: datetime | None = None
    config.truth_log_path.parent.mkdir(parents=True, exist_ok=True)
    with config.truth_log_path.open("a", encoding="utf-8") as truth_fh:
        try:
            for raw_line in lines:
                reading, event_ts, raw_bad = parse_line(raw_line, is_jsonl, datetime.now(timezone.utc))
                _emit_batch(publisher, config.topic, truth_fh, chaos.reload(datetime.now(timezone.utc)))
                pacer.wait(prev_ts, event_ts, config.speed_factor * chaos.active_speed_multiplier(event_ts))
                send_now = datetime.now(timezone.utc)
                _emit_batch(publisher, config.topic, truth_fh, chaos.reload(send_now))
                if event_ts is not None:
                    _emit_batch(publisher, config.topic, truth_fh, chaos.drain_due_delayed(send_now, event_ts))
                batch = ([(MALFORMED_KEY, raw_bad)], []) if reading is None else chaos.apply(reading, send_now)
                _emit_batch(publisher, config.topic, truth_fh, batch)
                prev_ts = event_ts if event_ts is not None else prev_ts
        finally:
            _emit_batch(publisher, config.topic, truth_fh, chaos.flush_all_delayed(datetime.now(timezone.utc)))
            publisher.flush()


def run_streamer(
    config: StreamerConfig,
    publisher: BrokerProducerPort | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    clock_fn: Callable[[], float] | None = None,
) -> None:
    _validate_config(config)
    is_jsonl = _is_jsonl_path(config.dataset_path)
    resolved_seed = config.seed if config.seed is not None else random.SystemRandom().randrange(1, 2**31)
    active_clock = clock_fn if clock_fn is not None else (time.monotonic if sleep_fn is time.sleep else None)
    pacer = _EventPacer(config.max_sleep_seconds, sleep_fn, active_clock)
    with _open_chronological_slice(config.dataset_path, is_jsonl, resolved_seed, config.max_events) as (
        start_index,
        first_line,
        line_iter,
    ):
        _, start_ts, _ = parse_line(first_line, is_jsonl, datetime.now(timezone.utc))
        _write_session_metadata(config, resolved_seed, start_index, start_ts)
        active_publisher = publisher or RedpandaProducer(config.bootstrap_servers, config.topic, config.num_partitions)
        _stream_lines(config, line_iter, active_publisher, pacer)


def _optional_int_env(name: str) -> int | None:
    raw_value = os.getenv(name)
    return int(raw_value) if raw_value else None


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="labsense-streamer")
    parser.add_argument(
        "--dataset", type=Path, default=Path(os.getenv("STREAMER_DATASET", "data/samples/sample_raw.jsonl"))
    )
    parser.add_argument("--scenario", type=Path, default=Path(os.getenv("STREAMER_SCENARIO", "scenarios/active.yaml")))
    parser.add_argument("--truth-log", type=Path, default=Path(os.getenv("STREAMER_TRUTH_LOG", "runs/truth_log.jsonl")))
    parser.add_argument(
        "--session-path", type=Path, default=Path(os.getenv("STREAMER_SESSION_PATH", "runs/streamer_session.json"))
    )
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"))
    parser.add_argument("--topic", default=os.getenv("STREAMER_TOPIC", SENSOR_RAW_TOPIC))
    parser.add_argument("--speed-factor", type=float, default=float(os.getenv("STREAMER_SPEED_FACTOR", "60.0")))
    parser.add_argument("--seed", type=int, default=_optional_int_env("STREAMER_SEED"))
    parser.add_argument("--max-events", type=int, default=_optional_int_env("STREAMER_MAX_EVENTS"))
    return parser


def _config_from_args(args: argparse.Namespace) -> StreamerConfig:
    return StreamerConfig(
        dataset_path=args.dataset,
        scenario_path=args.scenario,
        truth_log_path=args.truth_log,
        session_path=args.session_path,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        speed_factor=args.speed_factor,
        seed=args.seed,
        max_events=args.max_events,
    )


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = _build_arg_parser().parse_args(argv)
    config = _config_from_args(args)

    def _stop(_signum: int, _frame: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _stop)
    try:
        run_streamer(config)
    except KeyboardInterrupt:
        logger.info("Streamer interrupted; flushed buffered records and exiting.")


if __name__ == "__main__":
    main()
