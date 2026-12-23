from datetime import datetime, timedelta, timezone
import gzip
import json
import logging
import os
from pathlib import Path
from pydantic import ValidationError
import pytest
import yaml
from labsense.contracts import ChaosScenario, SensorReadingContract, TruthLogEntry
from labsense.ingestion.chaos import MAX_DELAY_MINUTES, ChaosInjector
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
            "start_event_time": "2004-03-17T08:05:00",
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
