from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
import gzip
import json
import logging
import os
from pathlib import Path
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from prometheus_client.parser import text_string_to_metric_families
import pyarrow.parquet as pq
from pydantic import ValidationError
import pytest
import yaml
from labsense.contracts import (
    ChaosScenario,
    DeviatingFeature,
    DLQEnvelope,
    FaultAlertPayload,
    PipelineAlertPayload,
    SensorLocation,
    SensorReadingContract,
    TruthLogEntry,
)
from labsense.ingestion.chaos import MAX_DELAY_MINUTES, ChaosInjector
from labsense.ingestion.ingestor import (
    RAW_PARQUET_SCHEMA,
    BrokerMessage,
    IngestorConfig,
    _build_arg_parser as _build_ingestor_arg_parser,
    _config_from_args as _ingestor_config_from_args,
    run_ingestor,
)
from labsense.ingestion.streamer import (
    MALFORMED_KEY,
    StreamerConfig,
    _build_arg_parser,
    _config_from_args,
    load_lines,
    load_scenario,
    parse_line,
    run_streamer,
)
from labsense.ingestion import webhook as webhook_mod
from labsense.ingestion.webhook import (
    WebhookConfig,
    _build_arg_parser as _build_webhook_arg_parser,
    _config_from_args as _webhook_config_from_args,
    create_app as create_webhook_app,
    main as webhook_main,
)

SAMPLE_RAW_JSONL = Path(__file__).resolve().parent.parent / "data" / "samples" / "sample_raw.jsonl"


class InMemoryProducer:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str, str]] = []
        self.flush_calls = 0

    def publish(self, topic: str, key: str, payload: str) -> None:
        self.messages.append((topic, key, payload))

    def flush(self, timeout_seconds: float = 10.0) -> None:
        _ = timeout_seconds
        self.flush_calls += 1


def _write_yaml(path: Path, payload: dict[str, object], bump_sec: int = 0) -> None:
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    if bump_sec:
        st = path.stat()
        os.utime(path, (st.st_atime + bump_sec, st.st_mtime + bump_sec))


def _reading(minutes: int, moteid: int = 1, temperature: float = 20.0) -> SensorReadingContract:
    ts = datetime(2004, 3, 17, 8, 0, 0, tzinfo=timezone.utc) + timedelta(minutes=minutes)
    return SensorReadingContract(
        event_time=ts,
        send_time=datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc),
        epoch=minutes,
        moteid=moteid,
        temperature=temperature,
        humidity=40.0,
        light=50.0,
        voltage=2.68,
    )


def test_load_lines_sorts_txt_supports_gz_and_preserves_malformed(tmp_path: Path) -> None:
    raw_txt = tmp_path / "unsorted.txt"
    raw_txt.write_text(
        "\n".join(
            [
                "2004-03-17 08:05:00.0 10 2 21.0 40.0 50.0 2.68",
                "2004-03-17 08:02:00.0 5 5    2.69",
                "2004-03-17 08:01:00.0 2 1 20.0 39.0 45.0 2.69",
                "2004-03-17 08:03:00.0 6 55 22.0 41.0 55.0 2.70",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    ordered = load_lines(raw_txt)
    assert [line.split()[1] for line in ordered] == ["08:01:00.0", "08:02:00.0", "08:03:00.0", "08:05:00.0"]

    now = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    valid, ts0, _ = parse_line(ordered[0], False, now)
    assert valid is not None and valid.moteid == 1 and ts0 is not None
    bad_cols, ts1, raw1 = parse_line(ordered[1], False, now)
    assert bad_cols is None and ts1 is not None and json.loads(raw1)["raw_line"] == ordered[1]
    bad_mote, ts2, raw2 = parse_line(ordered[2], False, now)
    assert bad_mote is None and ts2 is not None and json.loads(raw2)["raw_line"] == ordered[2]

    gz_path = tmp_path / "stream.txt.gz"
    with gzip.open(gz_path, "wt", encoding="utf-8") as fh:
        fh.write("2004-03-17 08:00:00.0 1 1 20.0 40.0 45.0 2.68\n")
    assert len(load_lines(gz_path)) == 1

    empty = tmp_path / "empty.txt"
    empty.write_text("\n  \n", encoding="utf-8")
    with pytest.raises(ValueError, match="no records"):
        load_lines(empty)


def test_reproducible_seed_session_metadata_and_baseline_jsonl(tmp_path: Path) -> None:
    scenario = tmp_path / "active.yaml"
    _write_yaml(scenario, {"enabled": False})
    prod_a, prod_b = InMemoryProducer(), InMemoryProducer()
    sleeps: list[float] = []
    sess_a, sess_b = tmp_path / "a.json", tmp_path / "b.json"

    run_streamer(
        StreamerConfig(
            dataset_path=SAMPLE_RAW_JSONL,
            scenario_path=scenario,
            truth_log_path=tmp_path / "t_a.jsonl",
            session_path=sess_a,
            seed=42,
            poll_interval_seconds=0.0,
        ),
        publisher=prod_a,
        sleep_fn=sleeps.append,
    )
    run_streamer(
        StreamerConfig(
            dataset_path=SAMPLE_RAW_JSONL,
            scenario_path=scenario,
            truth_log_path=tmp_path / "t_b.jsonl",
            session_path=sess_b,
            seed=42,
            poll_interval_seconds=0.0,
        ),
        publisher=prod_b,
        sleep_fn=lambda _: None,
    )

    meta_a = json.loads(sess_a.read_text(encoding="utf-8"))
    assert meta_a == json.loads(sess_b.read_text(encoding="utf-8"))
    assert meta_a["seed"] == 42 and meta_a["speed_factor"] == 60.0 and meta_a["start_event_time"]
    assert len(prod_a.messages) == len(prod_b.messages) == 53 - meta_a["start_index"]
    assert prod_a.flush_calls == 1
    assert all(topic == "sensor-raw" for topic, _, _ in prod_a.messages)
    assert sleeps and all(0.0 < s <= 5.0 for s in sleeps)

    malformed = [v for _, k, v in prod_a.messages if k == MALFORMED_KEY]
    valid = [(k, v) for _, k, v in prod_a.messages if k != MALFORMED_KEY]
    assert len(malformed) == 3
    for raw in malformed:
        with pytest.raises(ValidationError):
            SensorReadingContract.model_validate_json(raw)
    for k, raw in valid:
        parsed = SensorReadingContract.model_validate_json(raw)
        assert k == str(parsed.moteid) and parsed.send_time > parsed.event_time and parsed.event_id


def test_sorted_streaming_fast_path_max_events_and_unsorted_fallback(tmp_path: Path) -> None:
    scenario = tmp_path / "active.yaml"
    _write_yaml(scenario, {"enabled": False})

    sorted_gz = tmp_path / "sorted.txt.gz"
    with gzip.open(sorted_gz, "wt", encoding="utf-8") as fh:
        fh.write("2004-03-17 08:00:00.0 1 1 20.0 40.0 45.0 2.68\n\n")
        fh.write("2004-03-17 08:01:00.0 2 1 20.5 40.0 45.0 2.68\n")
        fh.write("2004-03-17 08:02:00.0 3 1 21.0 40.0 45.0 2.68\n")

    prod_zero = InMemoryProducer()
    sess_zero = tmp_path / "sess_zero.json"
    run_streamer(
        StreamerConfig(
            dataset_path=sorted_gz,
            scenario_path=scenario,
            truth_log_path=tmp_path / "t0.jsonl",
            session_path=sess_zero,
            seed=1,
            max_events=0,
            poll_interval_seconds=0.0,
        ),
        publisher=prod_zero,
        sleep_fn=lambda _: None,
    )
    assert prod_zero.messages == []
    assert json.loads(sess_zero.read_text(encoding="utf-8"))["start_event_time"] is not None

    prod_one = InMemoryProducer()
    run_streamer(
        StreamerConfig(
            dataset_path=sorted_gz,
            scenario_path=scenario,
            truth_log_path=tmp_path / "t1.jsonl",
            session_path=tmp_path / "sess_one.json",
            seed=1,
            max_events=1,
            poll_interval_seconds=0.0,
        ),
        publisher=prod_one,
        sleep_fn=lambda _: None,
    )
    assert len(prod_one.messages) == 1

    unsorted = tmp_path / "unsorted.txt"
    unsorted.write_text(
        "\n".join(
            [
                "2004-03-17 08:05:00.0 5 1 21.0 40.0 45.0 2.68",
                "2004-03-17 08:01:00.0 1 1 20.0 40.0 45.0 2.68",
                "2004-03-17 08:03:00.0 3 1 20.5 40.0 45.0 2.68",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    prod_unsorted = InMemoryProducer()
    run_streamer(
        StreamerConfig(
            dataset_path=unsorted,
            scenario_path=scenario,
            truth_log_path=tmp_path / "tu.jsonl",
            session_path=tmp_path / "sess_u.json",
            seed=1,
            poll_interval_seconds=0.0,
        ),
        publisher=prod_unsorted,
        sleep_fn=lambda _: None,
    )
    times = [SensorReadingContract.model_validate_json(v).event_time for _, _, v in prod_unsorted.messages]
    assert times == sorted(times) and len(times) >= 2


def test_chaos_c07_corrupt_preserves_event_id_and_truth_log_match(tmp_path: Path) -> None:
    scenario = tmp_path / "c07.yaml"
    _write_yaml(
        scenario,
        {
            "enabled": True,
            "scenario_id": "C07_corrupt_live",
            "fault_type": "corrupt",
            "target_motes": [],
            "magnitude": 0.5,
            "start_event_time": None,
            "duration_minutes": 60,
            "seed": 107,
        },
    )
    chaos = ChaosInjector(scenario, poll_interval_seconds=0.0)
    now = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    chaos.reload(now)

    bad_ids: list[str] = []
    truth_ids: list[str] = []
    modes: set[str] = set()
    for i in range(40):
        rec = _reading(i, moteid=(i % 10) + 1)
        assert rec.event_id is None
        msgs, entries = chaos.apply(rec, now)
        for e in entries:
            assert e.scenario_id == "C07_corrupt_live" and e.action == "corrupt"
            truth_ids.append(str(e.event_id))
            modes.add(str(e.mutated_value["corruption_mode"]))
        for k, payload in msgs:
            if k == MALFORMED_KEY:
                with pytest.raises(ValidationError):
                    SensorReadingContract.model_validate_json(payload)
                parsed_bad = json.loads(payload)
                assert isinstance(parsed_bad["event_id"], str) and len(parsed_bad["event_id"]) == 64
                bad_ids.append(parsed_bad["event_id"])
            else:
                SensorReadingContract.model_validate_json(payload)

    assert bad_ids and bad_ids == truth_ids
    assert modes == {"missing_field", "non_numeric_temperature", "invalid_moteid", "invalid_timestamp"}


def test_chaos_c09_late_shuffle_zero_loss_and_capped_delay(tmp_path: Path) -> None:
    scenario = tmp_path / "c09.yaml"
    _write_yaml(
        scenario,
        {
            "enabled": True,
            "scenario_id": "C09_late_shuffle_live",
            "fault_type": "late_shuffle",
            "target_motes": [],
            "magnitude": 0.4,
            "start_event_time": None,
            "duration_minutes": 60,
            "seed": 109,
        },
    )
    chaos = ChaosInjector(scenario, poll_interval_seconds=0.0)
    base_send = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    chaos.reload(base_send)
    inputs = [_reading(i, moteid=(i % 5) + 1) for i in range(30)]

    emitted: list[SensorReadingContract] = []
    truth: list[TruthLogEntry] = []
    for i, rec in enumerate(inputs):
        send_t = base_send + timedelta(seconds=i)
        due_msgs, due_truth = chaos.drain_due_delayed(send_t, rec.event_time)
        msgs, entries = chaos.apply(rec, send_t)
        emitted.extend(SensorReadingContract.model_validate_json(p) for _, p in due_msgs + msgs)
        truth.extend(due_truth + entries)
    end_msgs, end_truth = chaos.flush_all_delayed(base_send + timedelta(seconds=100))
    emitted.extend(SensorReadingContract.model_validate_json(p) for _, p in end_msgs)
    truth.extend(end_truth)

    assert len(emitted) == len(inputs)
    assert {c.resolved_event_id() for c in emitted} == {r.resolved_event_id() for r in inputs}
    assert truth and all(e.action == "delayed_shuffle" for e in truth)
    assert all(
        isinstance(e.mutated_value["delay_seconds"], (int, float))
        and e.mutated_value["delay_seconds"] <= MAX_DELAY_MINUTES * 60.0
        for e in truth
    )
    assert [c.event_time for c in emitted] != sorted(c.event_time for c in emitted)
    assert all(c.send_time > c.event_time for c in emitted)


def test_chaos_c01_to_c08_warnings_and_explicit_window(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    now = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)

    def run_fault(spec: dict[str, object], recs: list[SensorReadingContract]):
        p = tmp_path / f"{spec['scenario_id']}.yaml"
        _write_yaml(p, spec)
        chaos = ChaosInjector(p, poll_interval_seconds=0.0)
        chaos.reload(now)
        msgs, truth = [], []
        for r in recs:
            m, t = chaos.apply(r, now)
            msgs.extend(m)
            truth.extend(t)
        return msgs, truth

    recs = [_reading(0, moteid=17), _reading(60, moteid=17), _reading(60, moteid=2)]

    m1, t1 = run_fault(
        {
            "enabled": True,
            "scenario_id": "c01",
            "fault_type": "offset",
            "target_motes": [17],
            "magnitude": 5.0,
            "duration_minutes": 120,
            "seed": 1,
        },
        recs,
    )
    assert json.loads(m1[0][1])["temperature"] == pytest.approx(25.0)
    assert json.loads(m1[2][1])["temperature"] == pytest.approx(20.0)
    assert len(t1) == 2

    _, t2 = run_fault(
        {
            "enabled": True,
            "scenario_id": "c02",
            "fault_type": "spike",
            "target_motes": [17],
            "magnitude": 15.0,
            "duration_minutes": 120,
            "seed": 2,
        },
        [_reading(i, 17) for i in range(25)],
    )
    assert 0 < len(t2) < 25

    m3, _ = run_fault(
        {
            "enabled": True,
            "scenario_id": "c03",
            "fault_type": "slow_drift",
            "target_motes": [17],
            "magnitude": 2.0,
            "duration_minutes": 120,
            "seed": 3,
        },
        recs,
    )
    assert json.loads(m3[1][1])["temperature"] == pytest.approx(22.0)

    m4, t4 = run_fault(
        {
            "enabled": True,
            "scenario_id": "c04",
            "fault_type": "global_noise",
            "target_motes": [],
            "magnitude": 1.0,
            "duration_minutes": 120,
            "seed": 4,
        },
        recs,
    )
    assert len(t4) == 3 and json.loads(m4[0][1])["temperature"] != 20.0

    m5, _ = run_fault(
        {
            "enabled": True,
            "scenario_id": "c05",
            "fault_type": "global_drift",
            "target_motes": [],
            "magnitude": 3.5,
            "duration_minutes": 120,
            "seed": 5,
        },
        recs,
    )
    assert all(json.loads(p)["temperature"] == pytest.approx(23.5) for _, p in m5)

    m6, t6 = run_fault(
        {
            "enabled": True,
            "scenario_id": "c06",
            "fault_type": "dropout",
            "target_motes": [17],
            "magnitude": 1.0,
            "duration_minutes": 120,
            "seed": 6,
        },
        recs,
    )
    assert len(m6) == 1 and len(t6) == 2 and all(e.action == "dropped" for e in t6)

    with caplog.at_level(logging.WARNING):
        run_fault(
            {
                "enabled": True,
                "scenario_id": "c06_all",
                "fault_type": "dropout",
                "target_motes": [],
                "magnitude": 1.0,
                "duration_minutes": 10,
                "seed": 6,
            },
            recs[:1],
        )
    assert any("empty target_motes" in rec.message for rec in caplog.records)

    m8, t8 = run_fault(
        {
            "enabled": True,
            "scenario_id": "c08",
            "fault_type": "duplicate",
            "target_motes": [],
            "magnitude": 1.0,
            "duration_minutes": 120,
            "seed": 8,
        },
        recs[:2],
    )
    assert len(m8) == 4 and len(t8) == 2
    assert json.loads(m8[0][1])["event_id"] == json.loads(m8[1][1])["event_id"]

    mw, tw = run_fault(
        {
            "enabled": True,
            "scenario_id": "win",
            "fault_type": "offset",
            "target_motes": [],
            "magnitude": 6.0,
            "start_event_time": "2004-03-17T08:05:00Z",
            "duration_minutes": 5,
            "seed": 9,
        },
        [_reading(4), _reading(5), _reading(10), _reading(11)],
    )
    assert [json.loads(p)["temperature"] for _, p in mw] == [20.0, 26.0, 26.0, 20.0]
    assert len(tw) == 2


def test_hot_reload_c10_zero_lag_and_invalid_yaml_recovery(tmp_path: Path) -> None:
    dataset = tmp_path / "stream.txt"
    base = datetime(2004, 3, 17, 8, 0, 0, tzinfo=timezone.utc)
    dataset.write_text(
        "\n".join(
            f"{(base + timedelta(minutes=i)).strftime('%Y-%m-%d %H:%M:%S')}.0 {i} 1 20.0 40.0 50.0 2.68"
            for i in range(12)
        )
        + "\n",
        encoding="utf-8",
    )
    scenario = tmp_path / "active.yaml"
    _write_yaml(scenario, {"enabled": False})
    truth_log = tmp_path / "truth.jsonl"
    sleeps: list[float] = []

    class TriggerProducer(InMemoryProducer):
        def publish(self, topic: str, key: str, payload: str) -> None:
            super().publish(topic, key, payload)
            if len(self.messages) == 2:
                _write_yaml(
                    scenario,
                    {
                        "enabled": True,
                        "scenario_id": "C10_burst",
                        "fault_type": "volume_spike",
                        "target_motes": [17],
                        "magnitude": 10.0,
                        "duration_minutes": 3,
                        "seed": 110,
                    },
                    bump_sec=5,
                )

    producer = TriggerProducer()
    run_streamer(
        StreamerConfig(
            dataset_path=dataset,
            scenario_path=scenario,
            truth_log_path=truth_log,
            session_path=tmp_path / "session.json",
            speed_factor=60.0,
            seed=1,
            poll_interval_seconds=0.0,
        ),
        publisher=producer,
        sleep_fn=sleeps.append,
    )

    entries = [
        TruthLogEntry.model_validate_json(line)
        for line in truth_log.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(entries) == 4 and all(e.action == "volume_spike" for e in entries)
    assert sleeps[0] == pytest.approx(1.0)
    assert sleeps[1:5] == pytest.approx([0.1, 0.1, 0.1, 0.1])
    assert sleeps[5] == pytest.approx(1.0)

    chaos = ChaosInjector(scenario, poll_interval_seconds=0.0)
    now = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    chaos.reload(now)
    assert chaos.scenario.scenario_id == "C10_burst"
    scenario.write_text("enabled: [broken", encoding="utf-8")
    st = scenario.stat()
    os.utime(scenario, (st.st_atime + 10, st.st_mtime + 10))
    chaos.reload(now)
    assert chaos.scenario.scenario_id == "C10_burst"
    scenario.unlink()
    chaos.reload(now)
    assert chaos.scenario.enabled is False
    assert isinstance(load_scenario(tmp_path / "missing.yaml"), ChaosScenario)


def test_deadline_pacing_compensates_overshoot_and_clamps_stall(tmp_path: Path) -> None:
    dataset = tmp_path / "paced.txt"
    base = datetime(2004, 3, 17, 8, 0, 0, tzinfo=timezone.utc)
    dataset.write_text(
        "\n".join(
            f"{(base + timedelta(seconds=60 * i)).strftime('%Y-%m-%d %H:%M:%S')}.0 {i} 1 20.0 40.0 50.0 2.68"
            for i in range(6)
        )
        + "\n",
        encoding="utf-8",
    )
    scenario = tmp_path / "active.yaml"
    _write_yaml(scenario, {"enabled": False})

    clock = [100.0]
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        if len(sleeps) == 1:
            clock[0] += seconds + 0.25
        elif len(sleeps) == 2:
            clock[0] += seconds + 8.0
        else:
            clock[0] += seconds

    run_streamer(
        StreamerConfig(
            dataset_path=dataset,
            scenario_path=scenario,
            truth_log_path=tmp_path / "t_pace.jsonl",
            session_path=tmp_path / "s_pace.json",
            speed_factor=60.0,
            seed=2,
            max_sleep_seconds=5.0,
            poll_interval_seconds=0.0,
        ),
        publisher=InMemoryProducer(),
        sleep_fn=fake_sleep,
        clock_fn=lambda: clock[0],
    )
    assert sleeps[0] == pytest.approx(1.0)
    assert sleeps[1] == pytest.approx(0.75)
    assert sleeps[2] == pytest.approx(1.0)


def test_streamer_config_validation_and_cli_mapping(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="speed_factor"):
        run_streamer(StreamerConfig(dataset_path=SAMPLE_RAW_JSONL, speed_factor=0.0), publisher=InMemoryProducer())
    with pytest.raises(ValueError, match="max_events"):
        run_streamer(StreamerConfig(dataset_path=SAMPLE_RAW_JSONL, max_events=-1), publisher=InMemoryProducer())
    with pytest.raises(ValueError, match="max_sleep_seconds"):
        run_streamer(
            StreamerConfig(dataset_path=SAMPLE_RAW_JSONL, max_sleep_seconds=-0.5), publisher=InMemoryProducer()
        )

    args = _build_arg_parser().parse_args(
        ["--dataset", str(tmp_path / "in.txt"), "--speed-factor", "120", "--seed", "7", "--max-events", "10"]
    )
    cfg = _config_from_args(args)
    assert cfg.dataset_path == tmp_path / "in.txt"
    assert cfg.speed_factor == 120.0
    assert cfg.seed == 7
    assert cfg.max_events == 10


class InMemoryConsumer:
    def __init__(
        self,
        events: Sequence[BrokerMessage | None | BaseException],
        log: list[str] | None = None,
    ) -> None:
        self._events = list(events)
        self._index = 0
        self._log = log
        self.commit_calls = 0
        self.closed = False

    def poll(self, timeout_seconds: float) -> BrokerMessage | None:
        _ = timeout_seconds
        if self._index >= len(self._events):
            return None
        event = self._events[self._index]
        self._index += 1
        if isinstance(event, BaseException):
            raise event
        return event

    def commit_sync(self) -> None:
        self.commit_calls += 1
        if self._log is not None:
            self._log.append("commit_sync")

    def close(self) -> None:
        self.closed = True


def _broker_msg(payload: bytes | None, offset: int, partition: int = 0) -> BrokerMessage:
    return BrokerMessage(raw_value=payload, topic="sensor-raw", partition=partition, offset=offset)


def test_ingestor_edge_contract_dlq_extreme_temps_and_metrics(tmp_path: Path) -> None:
    events_log: list[str] = []

    class TrackingProducer(InMemoryProducer):
        def flush(self, timeout_seconds: float = 10.0) -> None:
            super().flush(timeout_seconds)
            events_log.append("dlq_flush")

    normal = _reading(0, moteid=1, temperature=21.5).model_dump_json().encode("utf-8")
    hot_spike = _reading(5, moteid=2, temperature=122.15).model_dump_json().encode("utf-8")
    cold_spike = _reading(10, moteid=3, temperature=-40.0).model_dump_json().encode("utf-8")
    missing_fields = json.dumps(
        {"event_time": "2004-03-17T08:00:00Z", "send_time": "2026-12-23T10:00:00Z", "epoch": 1, "moteid": 1}
    ).encode("utf-8")
    bad_temp = _reading(11, moteid=4).model_dump(mode="json")
    bad_temp["temperature"] = "ERR"
    bad_mote = _reading(12, moteid=5).model_dump(mode="json")
    bad_mote["moteid"] = 999
    nan_temp = _reading(13, moteid=6).model_dump(mode="json")
    nan_temp["temperature"] = "NaN"
    bad_ts = _reading(14, moteid=7).model_dump(mode="json")
    bad_ts["event_time"] = "not-a-timestamp"

    messages: list[BrokerMessage | None | BaseException] = [
        _broker_msg(normal, 0),
        _broker_msg(hot_spike, 1),
        _broker_msg(cold_spike, 2),
        _broker_msg(None, 3),
        _broker_msg(b"\xff\xfe", 4),
        _broker_msg(b"{broken", 5),
        _broker_msg(missing_fields, 6),
        _broker_msg(json.dumps(bad_temp).encode("utf-8"), 7),
        _broker_msg(json.dumps(bad_mote).encode("utf-8"), 8),
        _broker_msg(json.dumps(nan_temp).encode("utf-8"), 9),
        _broker_msg(json.dumps(bad_ts).encode("utf-8"), 10),
    ]
    valid_before = REGISTRY.get_sample_value("labsense_ingest_valid_total") or 0.0
    dlq_nan_before = REGISTRY.get_sample_value("labsense_ingest_dlq_total", {"reason": "value_error"}) or 0.0
    latency_before = REGISTRY.get_sample_value("labsense_ingest_batch_latency_seconds_count") or 0.0

    consumer = InMemoryConsumer(messages, log=events_log)
    dlq_prod = TrackingProducer()
    raw_dir, dlq_dir = tmp_path / "raw", tmp_path / "dlq"
    run_ingestor(
        IngestorConfig(raw_dir=raw_dir, dlq_dir=dlq_dir, metrics_port=None, max_messages=len(messages)),
        consumer=consumer,
        dlq_producer=dlq_prod,
    )

    assert consumer.commit_calls == 1 and consumer.closed
    assert events_log == ["dlq_flush", "commit_sync"]

    parquet_files = list(raw_dir.rglob("*.parquet"))
    assert len(parquet_files) == 1
    pf = pq.ParquetFile(parquet_files[0])
    assert pf.metadata.row_group(0).column(0).compression == "ZSTD"
    table = pf.read()
    assert table.schema == RAW_PARQUET_SCHEMA
    assert sorted(table.column("temperature").to_pylist()) == pytest.approx([-40.0, 21.5, 122.15])
    assert all(isinstance(eid, str) and len(eid) == 64 for eid in table.column("event_id").to_pylist())

    assert len(dlq_prod.messages) == 8 and dlq_prod.flush_calls == 1
    assert all(topic == "sensor-dlq" for topic, _, _ in dlq_prod.messages)
    envelopes = [DLQEnvelope.model_validate_json(payload) for _, _, payload in dlq_prod.messages]
    assert {e.reason for e in envelopes} == {
        "empty_payload",
        "decode_error",
        "json_invalid",
        "missing",
        "float_parsing",
        "less_than_equal",
        "value_error",
        "datetime_from_date_parsing",
    }
    assert all(e.errors and e.topic == "sensor-raw" for e in envelopes)

    dlq_files = list(dlq_dir.glob("dlq_*.jsonl"))
    assert len(dlq_files) == 1
    disk_envelopes = [
        DLQEnvelope.model_validate_json(line) for line in dlq_files[0].read_text(encoding="utf-8").splitlines()
    ]
    assert len(disk_envelopes) == 8

    assert (REGISTRY.get_sample_value("labsense_ingest_valid_total") or 0.0) - valid_before == 3.0
    assert (
        REGISTRY.get_sample_value("labsense_ingest_dlq_total", {"reason": "value_error"}) or 0.0
    ) - dlq_nan_before == 1.0
    assert (REGISTRY.get_sample_value("labsense_ingest_batch_latency_seconds_count") or 0.0) - latency_before >= 1.0


def test_ingestor_dedup_c08_preserves_event_id_and_immutable_late_partitions(tmp_path: Path) -> None:
    sample_first = SAMPLE_RAW_JSONL.read_text(encoding="utf-8").splitlines()[0]
    expected_sample_id = json.loads(sample_first)["event_id"]
    dup_no_id = _reading(0, moteid=7, temperature=20.5).model_dump_json()
    late_08 = _reading(5, moteid=7, temperature=20.7).model_dump_json()
    tz_shifted = json.dumps(
        {
            "event_time": "2004-03-17T23:30:00-05:00",
            "send_time": "2026-12-23T10:05:00Z",
            "epoch": 99,
            "moteid": 8,
            "temperature": 22.0,
            "humidity": 41.0,
            "light": 50.0,
            "voltage": 2.68,
        }
    )

    raw_dir, dlq_dir = tmp_path / "raw", tmp_path / "dlq"
    batch1_msgs = [
        _broker_msg(sample_first.encode("utf-8"), 0),
        _broker_msg(sample_first.encode("utf-8"), 1),
        _broker_msg(dup_no_id.encode("utf-8"), 2),
        _broker_msg(dup_no_id.encode("utf-8"), 3),
    ]
    run_ingestor(
        IngestorConfig(raw_dir=raw_dir, dlq_dir=dlq_dir, max_batch_records=4, metrics_port=None, max_messages=4),
        consumer=InMemoryConsumer(batch1_msgs),
        dlq_producer=InMemoryProducer(),
    )
    hour08_dir = raw_dir / "event_date=2004-03-17" / "event_hour=08"
    first_hour08_files = list(hour08_dir.glob("batch_*.parquet"))
    assert len(first_hour08_files) == 1
    first_bytes = first_hour08_files[0].read_bytes()

    batch2_msgs = [_broker_msg(late_08.encode("utf-8"), 4), _broker_msg(tz_shifted.encode("utf-8"), 5)]
    run_ingestor(
        IngestorConfig(raw_dir=raw_dir, dlq_dir=dlq_dir, max_batch_records=2, metrics_port=None, max_messages=2),
        consumer=InMemoryConsumer(batch2_msgs),
        dlq_producer=InMemoryProducer(),
    )
    assert len(list(hour08_dir.glob("batch_*.parquet"))) == 2
    assert first_hour08_files[0].read_bytes() == first_bytes
    assert len(list((raw_dir / "event_date=2004-03-18" / "event_hour=04").glob("batch_*.parquet"))) == 1

    full_table = pq.read_table(raw_dir)
    assert full_table.num_rows == 4
    assert expected_sample_id in full_table.column("event_id").to_pylist()
    assert not list(raw_dir.rglob("*.tmp"))


def test_streamer_to_ingestor_c07_and_c09_truth_log_match(tmp_path: Path) -> None:
    dataset = tmp_path / "stream.txt"
    base = datetime(2004, 3, 17, 8, 0, 0, tzinfo=timezone.utc)
    dataset.write_text(
        "\n".join(
            f"{(base + timedelta(minutes=2 * i)).strftime('%Y-%m-%d %H:%M:%S')}.0 {i} {(i % 5) + 1} 20.5 40.0 50.0 2.68"
            for i in range(40)
        )
        + "\n",
        encoding="utf-8",
    )

    c07_yaml = tmp_path / "c07.yaml"
    _write_yaml(
        c07_yaml,
        {
            "enabled": True,
            "scenario_id": "C07_corrupt_live",
            "fault_type": "corrupt",
            "target_motes": [],
            "magnitude": 0.3,
            "duration_minutes": 120,
            "seed": 107,
        },
    )
    c07_truth = tmp_path / "c07_truth.jsonl"
    c07_prod = InMemoryProducer()
    run_streamer(
        StreamerConfig(
            dataset_path=dataset,
            scenario_path=c07_yaml,
            truth_log_path=c07_truth,
            session_path=tmp_path / "c07_sess.json",
            seed=1,
            poll_interval_seconds=0.0,
        ),
        publisher=c07_prod,
        sleep_fn=lambda _: None,
    )
    c07_raw, c07_dlq_dir = tmp_path / "c07_raw", tmp_path / "c07_dlq"
    c07_dlq_prod = InMemoryProducer()
    c07_broker_msgs = [_broker_msg(payload.encode("utf-8"), i) for i, (_, _, payload) in enumerate(c07_prod.messages)]
    run_ingestor(
        IngestorConfig(
            raw_dir=c07_raw,
            dlq_dir=c07_dlq_dir,
            max_batch_records=10,
            metrics_port=None,
            max_messages=len(c07_broker_msgs),
        ),
        consumer=InMemoryConsumer(c07_broker_msgs),
        dlq_producer=c07_dlq_prod,
    )
    c07_truth_ids = [
        TruthLogEntry.model_validate_json(line).event_id
        for line in c07_truth.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    c07_dlq_ids = [
        json.loads(DLQEnvelope.model_validate_json(p).raw_payload)["event_id"] for _, _, p in c07_dlq_prod.messages
    ]
    assert c07_truth_ids and c07_dlq_ids == c07_truth_ids
    assert pq.read_table(c07_raw).num_rows == len(c07_prod.messages) - len(c07_truth_ids)

    c09_yaml = tmp_path / "c09.yaml"
    _write_yaml(
        c09_yaml,
        {
            "enabled": True,
            "scenario_id": "C09_late_shuffle_live",
            "fault_type": "late_shuffle",
            "target_motes": [],
            "magnitude": 0.35,
            "duration_minutes": 15,
            "seed": 109,
        },
    )
    c09_truth = tmp_path / "c09_truth.jsonl"
    c09_prod = InMemoryProducer()
    run_streamer(
        StreamerConfig(
            dataset_path=dataset,
            scenario_path=c09_yaml,
            truth_log_path=c09_truth,
            session_path=tmp_path / "c09_sess.json",
            seed=1,
            poll_interval_seconds=0.0,
        ),
        publisher=c09_prod,
        sleep_fn=lambda _: None,
    )
    c09_raw = tmp_path / "c09_raw"
    c09_dlq_prod = InMemoryProducer()
    c09_broker_msgs = [_broker_msg(payload.encode("utf-8"), i) for i, (_, _, payload) in enumerate(c09_prod.messages)]
    run_ingestor(
        IngestorConfig(
            raw_dir=c09_raw,
            dlq_dir=tmp_path / "c09_dlq",
            max_batch_records=8,
            metrics_port=None,
            max_messages=len(c09_broker_msgs),
        ),
        consumer=InMemoryConsumer(c09_broker_msgs),
        dlq_producer=c09_dlq_prod,
    )
    assert c09_dlq_prod.messages == []
    c09_table = pq.read_table(c09_raw)
    c09_rows = {row["event_id"]: row for row in c09_table.to_pylist()}
    c09_truth_entries = [
        TruthLogEntry.model_validate_json(line)
        for line in c09_truth.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert c09_truth_entries and c09_table.num_rows == len(c09_prod.messages)
    for entry in c09_truth_entries:
        assert entry.event_time is not None
        row = c09_rows[str(entry.event_id)]
        assert row["send_time"] > row["event_time"]
        assert str(row["event_date"]) == entry.event_time.strftime("%Y-%m-%d")
        assert int(row["event_hour"]) == entry.event_time.hour
        expected_dir = c09_raw / f"event_date={entry.event_time:%Y-%m-%d}" / f"event_hour={entry.event_time:%H}"
        assert entry.event_id in pq.read_table(expected_dir).column("event_id").to_pylist()


def test_ingestor_age_flush_sigint_zero_loss_and_cli(tmp_path: Path) -> None:
    raw_dir, dlq_dir = tmp_path / "raw", tmp_path / "dlq"
    clock_ticks = iter([0.0, 2.5, 5.0, 5.1])
    age_consumer = InMemoryConsumer(
        [
            _broker_msg(_reading(0).model_dump_json().encode("utf-8"), 0),
            None,
            None,
            _broker_msg(_reading(1).model_dump_json().encode("utf-8"), 1),
        ]
    )
    run_ingestor(
        IngestorConfig(
            raw_dir=raw_dir,
            dlq_dir=dlq_dir,
            max_batch_records=500,
            max_batch_age_seconds=2.0,
            metrics_port=None,
            max_messages=2,
        ),
        consumer=age_consumer,
        dlq_producer=InMemoryProducer(),
        clock_fn=lambda: next(clock_ticks),
    )
    assert age_consumer.commit_calls == 2 and pq.read_table(raw_dir).num_rows == 2

    sig_raw = tmp_path / "sig_raw"
    sig_consumer = InMemoryConsumer(
        [_broker_msg(_reading(2).model_dump_json().encode("utf-8"), 0), KeyboardInterrupt()]
    )
    run_ingestor(
        IngestorConfig(raw_dir=sig_raw, dlq_dir=tmp_path / "sig_dlq", metrics_port=None),
        consumer=sig_consumer,
        dlq_producer=InMemoryProducer(),
    )
    assert sig_consumer.commit_calls == 1 and sig_consumer.closed and pq.read_table(sig_raw).num_rows == 1

    class FailingProducer(InMemoryProducer):
        def flush(self, timeout_seconds: float = 10.0) -> None:
            raise RuntimeError("broker unreachable")

    fail_consumer = InMemoryConsumer([_broker_msg(b"{bad", 0)])
    with pytest.raises(RuntimeError, match="broker unreachable"):
        run_ingestor(
            IngestorConfig(raw_dir=tmp_path / "f_raw", dlq_dir=tmp_path / "f_dlq", metrics_port=None, max_messages=1),
            consumer=fail_consumer,
            dlq_producer=FailingProducer(),
        )
    assert fail_consumer.commit_calls == 0 and fail_consumer.closed

    zero_consumer = InMemoryConsumer([_broker_msg(_reading(0).model_dump_json().encode("utf-8"), 0)])
    run_ingestor(
        IngestorConfig(raw_dir=tmp_path / "z_raw", dlq_dir=tmp_path / "z_dlq", metrics_port=None, max_messages=0),
        consumer=zero_consumer,
        dlq_producer=InMemoryProducer(),
    )
    assert zero_consumer.commit_calls == 0 and zero_consumer.closed and not (tmp_path / "z_raw").exists()

    with pytest.raises(ValueError, match="max_batch_records"):
        run_ingestor(
            IngestorConfig(max_batch_records=0, metrics_port=None),
            consumer=zero_consumer,
            dlq_producer=InMemoryProducer(),
        )
    with pytest.raises(ValueError, match="max_batch_age_seconds"):
        run_ingestor(
            IngestorConfig(max_batch_age_seconds=0.0, metrics_port=None),
            consumer=zero_consumer,
            dlq_producer=InMemoryProducer(),
        )
    with pytest.raises(ValueError, match="max_messages"):
        run_ingestor(
            IngestorConfig(max_messages=-1, metrics_port=None), consumer=zero_consumer, dlq_producer=InMemoryProducer()
        )
    with pytest.raises(ValueError, match="metrics_port"):
        run_ingestor(IngestorConfig(metrics_port=70000), consumer=zero_consumer, dlq_producer=InMemoryProducer())

    args = _build_ingestor_arg_parser().parse_args(
        [
            "--raw-dir",
            str(tmp_path / "r"),
            "--dlq-dir",
            str(tmp_path / "d"),
            "--max-batch-records",
            "25",
            "--metrics-port",
            "0",
            "--max-messages",
            "10",
        ]
    )
    ing_cfg = _ingestor_config_from_args(args)
    assert ing_cfg.raw_dir == tmp_path / "r" and ing_cfg.dlq_dir == tmp_path / "d"
    assert ing_cfg.max_batch_records == 25 and ing_cfg.metrics_port is None and ing_cfg.max_messages == 10


def _fault_alert(alert_id: str, moteid: int = 17, score: float = 0.96, minute: int = 20) -> FaultAlertPayload:
    return FaultAlertPayload(
        alert_id=alert_id,
        moteid=moteid,
        lokasi=SensorLocation(x=1.5, y=8.0),
        waktu=datetime(2004, 3, 18, 14, minute, 0, tzinfo=timezone.utc),
        fitur_menyimpang=[DeviatingFeature(feature="temp_diff_nb", value=6.4, baseline_mean=0.05)],
        fault_score=score,
        model_version="v1-prod",
        consecutive_windows=2,
    )


def _pipeline_alert(alert_id: str, task_name: str = "feature_build") -> PipelineAlertPayload:
    return PipelineAlertPayload(
        alert_id=alert_id,
        flow_name="labsense-loop",
        task_name=task_name,
        run_id=f"run-{alert_id}",
        interval_start=datetime(2004, 3, 18, 14, 0, 0, tzinfo=timezone.utc),
        interval_end=datetime(2004, 3, 18, 14, 30, 0, tzinfo=timezone.utc),
        error_type="RuntimeError",
        message="injected <script>alert(1)</script> failure",
        occurred_at=datetime(2004, 3, 18, 14, 31, 0, tzinfo=timezone.utc),
    )


def test_webhook_durable_jsonl_persistence_reload_and_corrupt_line_skip(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cfg = WebhookConfig(runs_dir=tmp_path)
    fault_one = _fault_alert("f-1", moteid=17)
    pipe_one = _pipeline_alert("p-1")
    with TestClient(create_webhook_app(cfg)) as first_client:
        assert first_client.get("/health").json() == {"status": "ok", "fault_alerts": 0, "pipeline_alerts": 0}
        assert not (tmp_path / "alerts.jsonl").exists()
        assert first_client.post("/alerts", json=fault_one.model_dump(mode="json")).json() == {
            "status": "received",
            "alert_id": "f-1",
        }
        assert first_client.post("/pipeline-alerts", json=pipe_one.model_dump(mode="json")).json() == {
            "status": "received",
            "alert_id": "p-1",
        }

        bad_payload = fault_one.model_dump(mode="json")
        bad_payload["moteid"] = 99
        assert first_client.post("/alerts", json=bad_payload).status_code == 422

        nan_feature_body = (
            '{"alert_id":"f-nan","moteid":17,"lokasi":{"x":1.5,"y":8.0},"waktu":"2004-03-18T14:20:00Z",'
            '"fitur_menyimpang":[{"feature":"temp_diff_nb","value":NaN,"baseline_mean":0.05}],'
            '"fault_score":0.96,"model_version":"v1-prod","consecutive_windows":2}'
        )
        inf_location_body = nan_feature_body.replace('"value":NaN', '"value":6.4').replace('"x":1.5', '"x":Infinity')
        overflow_value_body = nan_feature_body.replace('"value":NaN', '"value":1e400')
        str_nan_value_body = nan_feature_body.replace('"value":NaN', '"value":"NaN"')
        headers = {"content-type": "application/json"}
        for raw_body in (nan_feature_body, inf_location_body, overflow_value_body, str_nan_value_body):
            assert first_client.post("/alerts", content=raw_body, headers=headers).status_code == 422

        valid_json = fault_one.model_dump_json()
        for bad_token, expected_repr in (("NaN", "nan"), ("Infinity", "inf"), ("-Infinity", "-inf"), ("1e400", "inf")):
            bad_score_body = valid_json.replace('"fault_score":0.96', f'"fault_score":{bad_token}')
            score_resp = first_client.post("/alerts", content=bad_score_body, headers=headers)
            assert score_resp.status_code == 422
            assert score_resp.json()["detail"][0]["input"] == expected_repr

        nan_mote_resp = first_client.post(
            "/alerts", content=valid_json.replace('"moteid":17', '"moteid":NaN'), headers=headers
        )
        assert nan_mote_resp.status_code == 422 and nan_mote_resp.json()["detail"][0]["input"] == "nan"

        nan_pipe_body = pipe_one.model_dump_json().replace('"flow_name":"labsense-loop"', '"flow_name":NaN')
        nan_pipe_resp = first_client.post("/pipeline-alerts", content=nan_pipe_body, headers=headers)
        assert nan_pipe_resp.status_code == 422 and nan_pipe_resp.json()["detail"][0]["input"] == "nan"

        assert [row["alert_id"] for row in first_client.get("/alerts").json()] == ["f-1"]
        assert [row["alert_id"] for row in first_client.get("/pipeline-alerts").json()] == ["p-1"]

    alerts_file = tmp_path / "alerts.jsonl"
    pipeline_file = tmp_path / "pipeline_alerts.jsonl"
    assert len(alerts_file.read_text(encoding="utf-8").splitlines()) == 1
    assert len(pipeline_file.read_text(encoding="utf-8").splitlines()) == 1

    with alerts_file.open("ab") as handle:
        handle.write(b"\n{corrupt_truncated_json\n\xff\xfe\n")
        handle.write((nan_feature_body + "\n").encode("utf-8"))
        handle.write((inf_location_body + "\n").encode("utf-8"))
        handle.write((overflow_value_body + "\n").encode("utf-8"))
        handle.write((_fault_alert("f-2", moteid=4, minute=25).model_dump_json() + "\n").encode("utf-8"))

    with caplog.at_level(logging.WARNING), TestClient(create_webhook_app(cfg)) as restarted_client:
        for line_no in (3, 4, 5, 6, 7):
            assert any(f"Skipping corrupt JSONL line {line_no}" in rec.message for rec in caplog.records)
        assert restarted_client.get("/health").json() == {"status": "ok", "fault_alerts": 2, "pipeline_alerts": 1}
        assert [row["alert_id"] for row in restarted_client.get("/alerts").json()] == ["f-1", "f-2"]
        assert [row["alert_id"] for row in restarted_client.get("/pipeline-alerts").json()] == ["p-1"]
        metrics_resp = restarted_client.get("/metrics")
        assert metrics_resp.status_code == 200 and "text/plain" in metrics_resp.headers["content-type"]
        samples = {
            (sample.name, tuple(sorted(sample.labels.items()))): sample.value
            for family in text_string_to_metric_families(metrics_resp.text)
            for sample in family.samples
        }
        assert samples[("labsense_webhook_fault_alerts_total", ())] == 2.0
        assert samples[("labsense_webhook_pipeline_alerts_total", ())] == 1.0
        assert samples[("labsense_webhook_fault_alerts_by_mote_total", (("moteid", "17"),))] == 1.0
        assert samples[("labsense_webhook_fault_alerts_by_mote_total", (("moteid", "4"),))] == 1.0


def test_webhook_metrics_exposition_bounds_and_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert isinstance(webhook_mod.app, FastAPI)
    route_paths = {getattr(route, "path", None) for route in webhook_mod.app.routes}
    assert {"/alerts", "/pipeline-alerts", "/health", "/metrics"} <= route_paths
    assert "/dashboard" not in route_paths and "/metrics-summary" not in route_paths

    monkeypatch.setattr(webhook_mod, "RECENT_ALERT_METRIC_LIMIT", 2)
    cfg = WebhookConfig(runs_dir=tmp_path)
    with TestClient(create_webhook_app(cfg)) as client:
        for idx, mote in enumerate((17, 4, 17), start=1):
            client.post("/alerts", json=_fault_alert(f"a-{idx}", moteid=mote, minute=10 + idx).model_dump(mode="json"))
        for idx in range(1, 4):
            client.post(
                "/pipeline-alerts",
                json=_pipeline_alert(f"p-{idx}", task_name=f"task_{idx}").model_dump(mode="json"),
            )

        resp = client.get("/metrics")
        assert resp.status_code == 200
        families = {family.name: family for family in text_string_to_metric_families(resp.text)}
        recent_faults = families["labsense_webhook_recent_fault_alert"].samples
        recent_pipes = families["labsense_webhook_recent_pipeline_alert"].samples
        assert [s.labels["alert_id"] for s in recent_faults] == ["a-3", "a-2"]
        assert recent_faults[0].value == pytest.approx(0.96)
        assert recent_faults[0].labels["lokasi"] == "(1.5, 8.0)"
        assert "temp_diff_nb=6.40" in recent_faults[0].labels["fitur_menyimpang"]
        assert [s.labels["alert_id"] for s in recent_pipes] == ["p-3", "p-2"]

        by_mote = {
            s.labels["moteid"]: s.value
            for s in families["labsense_webhook_fault_alerts_by_mote"].samples
            if s.name.endswith("_total")
        }
        assert by_mote == {"4": 1.0, "17": 2.0}

    monkeypatch.setenv("WEBHOOK_PORT", "not-an-int")
    with pytest.raises(ValueError, match="port"):
        webhook_main(["--port", "70000"])
    args = _build_webhook_arg_parser().parse_args(["--runs-dir", str(tmp_path / "r")])
    assert _webhook_config_from_args(args).runs_dir == tmp_path / "r"
