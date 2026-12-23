from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
from pydantic import ValidationError
import pytest
import yaml
from labsense.contracts import SensorReadingContract, TruthLogEntry
from labsense.ingestion.chaos import MALFORMED_KEY, MAX_DELAY_MINUTES, ChaosInjector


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
