from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import random
import time
from pydantic import ValidationError
import yaml
from labsense.contracts import ChaosScenario, FaultType, SensorReadingContract, TruthLogEntry

logger = logging.getLogger(__name__)

MALFORMED_KEY = "malformed"
SPIKE_PROBABILITY = 0.2
MIN_DELAY_SECONDS = 60.0
DEFAULT_DELAY_MINUTES = 5
MAX_DELAY_MINUTES = 15
CORRUPTION_MODES = ("missing_field", "non_numeric_temperature", "invalid_moteid", "invalid_timestamp")

ChaosBatch = tuple[list[tuple[str, str]], list[TruthLogEntry]]
DelayedItem = tuple[SensorReadingContract, datetime, float, str, int]
TempDeltaFn = Callable[[ChaosScenario, datetime, datetime, random.Random], float | None]


def ensure_utc(timestamp: datetime) -> datetime:
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=timezone.utc)
    return timestamp.astimezone(timezone.utc)


def format_utc_iso(timestamp: datetime) -> str:
    return ensure_utc(timestamp).isoformat().replace("+00:00", "Z")


def load_scenario(path: Path) -> ChaosScenario:
    if not path.exists():
        return ChaosScenario()
    with path.open("r", encoding="utf-8") as handle:
        return ChaosScenario.model_validate(yaml.safe_load(handle) or {})


def normalize_reading(reading: SensorReadingContract, send_time: datetime) -> SensorReadingContract:
    return reading.model_copy(
        update={
            "event_time": ensure_utc(reading.event_time),
            "send_time": ensure_utc(send_time),
            "event_id": reading.resolved_event_id(),
        }
    )


def encode_reading(reading: SensorReadingContract, send_time: datetime) -> str:
    return normalize_reading(reading, send_time).model_dump_json()


def _clamp_ratio(magnitude: float) -> float:
    return max(0.0, min(1.0, magnitude))


def _slow_drift_delta(
    scenario: ChaosScenario,
    event_utc: datetime,
    window_start: datetime,
    _rng: random.Random,
) -> float:
    elapsed_hours = max(0.0, (event_utc - window_start).total_seconds() / 3600.0)
    return scenario.magnitude * elapsed_hours


_TEMP_DELTAS: dict[FaultType, TempDeltaFn] = {
    "offset": lambda sc, _ev, _ws, _rng: sc.magnitude,
    "global_drift": lambda sc, _ev, _ws, _rng: sc.magnitude,
    "spike": lambda sc, _ev, _ws, rng: sc.magnitude if rng.random() < SPIKE_PROBABILITY else None,
    "slow_drift": _slow_drift_delta,
    "global_noise": lambda sc, _ev, _ws, rng: rng.gauss(0.0, abs(sc.magnitude)),
}


def _corrupt_payload(payload: dict[str, object], mode: str) -> None:
    if mode == "missing_field":
        payload.pop("temperature", None)
        payload.pop("humidity", None)
    elif mode == "non_numeric_temperature":
        payload["temperature"] = "ERR"
    elif mode == "invalid_moteid":
        payload["moteid"] = 999
    else:
        payload["event_time"] = "not-a-timestamp"


def _warn_scenario_edge_cases(scenario: ChaosScenario) -> None:
    if not scenario.enabled:
        return
    if scenario.fault_type == "dropout" and not scenario.target_motes:
        logger.warning("Dropout scenario %s has empty target_motes; all motes will be dropped", scenario.scenario_id)
    if scenario.fault_type == "volume_spike" and scenario.target_motes:
        logger.warning("volume_spike scenario %s ignores target_motes", scenario.scenario_id)
    if scenario.fault_type == "volume_spike" and scenario.magnitude <= 1.0:
        logger.warning(
            "volume_spike scenario %s magnitude %.2f <= 1.0 has no speedup", scenario.scenario_id, scenario.magnitude
        )


def _build_truth_entry(
    reading: SensorReadingContract,
    send_utc: datetime,
    detail: tuple[str, Mapping[str, object], Mapping[str, object]],
    scenario_meta: tuple[str, FaultType, int],
) -> TruthLogEntry:
    action, original_value, mutated_value = detail
    scenario_id, fault_type, seed = scenario_meta
    return TruthLogEntry(
        scenario_id=scenario_id,
        fault_type=fault_type,
        moteid=reading.moteid,
        event_id=reading.resolved_event_id(),
        event_time=ensure_utc(reading.event_time),
        send_time=send_utc,
        original_value=dict(original_value),
        mutated_value=dict(mutated_value),
        action=action,
        seed=seed,
    )


class ChaosInjector:
    def __init__(self, scenario_path: Path, poll_interval_seconds: float = 1.0) -> None:
        self._path = scenario_path
        self._poll_interval = max(0.0, poll_interval_seconds)
        self._last_poll = -1.0
        self._last_sig: tuple[int, int] | None = None
        self.scenario = ChaosScenario()
        self._rng = random.Random(self.scenario.seed)
        self._window_start: datetime | None = None
        self._delayed: list[DelayedItem] = []
        self._fault_handlers: dict[FaultType, Callable[[SensorReadingContract, datetime, datetime], ChaosBatch]] = {
            "dropout": self._apply_dropout,
            "corrupt": self._apply_corrupt,
            "duplicate": self._apply_duplicate,
            "late_shuffle": self._apply_late_shuffle,
            "volume_spike": self._apply_volume_spike,
        }

    def reload(self, send_time: datetime) -> ChaosBatch:
        now = time.monotonic()
        if self._last_poll >= 0.0 and (now - self._last_poll) < self._poll_interval:
            return [], []
        self._last_poll = now
        sig = self._read_stat_signature()
        if sig == self._last_sig:
            return [], []
        loaded = self._safe_load_scenario(sig)
        if loaded is None:
            return [], []
        self._last_sig = sig
        if loaded == self.scenario:
            return [], []
        flushed = self.flush_all_delayed(send_time)
        self._activate_scenario(loaded)
        return flushed

    def active_speed_multiplier(self, event_time: datetime | None) -> float:
        sc = self.scenario
        if not sc.enabled or sc.fault_type != "volume_spike" or event_time is None:
            return 1.0
        event_utc = ensure_utc(event_time)
        window_start = self._window_start or event_utc
        if event_utc < window_start:
            return 1.0
        if sc.duration_minutes > 0 and event_utc > window_start + timedelta(minutes=sc.duration_minutes):
            return 1.0
        return max(1.0, sc.magnitude)

    def drain_due_delayed(self, send_time: datetime, current_event_time: datetime) -> ChaosBatch:
        if not self._delayed:
            return [], []
        current_utc = ensure_utc(current_event_time)
        due = [entry for entry in self._delayed if entry[1] <= current_utc]
        if not due:
            return [], []
        self._delayed = [entry for entry in self._delayed if entry[1] > current_utc]
        return self._release_delayed(due, send_time, current_utc)

    def flush_all_delayed(self, send_time: datetime) -> ChaosBatch:
        if not self._delayed:
            return [], []
        pending = list(self._delayed)
        self._delayed.clear()
        return self._release_delayed(pending, send_time, None)

    def apply(self, reading: SensorReadingContract, send_time: datetime) -> ChaosBatch:
        send_utc = ensure_utc(send_time)
        event_utc = ensure_utc(reading.event_time)
        if not self._is_targeted(reading, event_utc):
            return self._passthrough(reading, send_utc)
        delta_fn = _TEMP_DELTAS.get(self.scenario.fault_type)
        if delta_fn is not None:
            delta = delta_fn(self.scenario, event_utc, self._window_start or event_utc, self._rng)
            return self._apply_temperature_shift(reading, send_utc, delta)
        handler = self._fault_handlers.get(self.scenario.fault_type)
        if handler is not None:
            return handler(reading, send_utc, event_utc)
        return self._passthrough(reading, send_utc)

    def _is_targeted(self, reading: SensorReadingContract, event_utc: datetime) -> bool:
        sc = self.scenario
        if not sc.enabled or sc.fault_type == "none" or not self._in_window(event_utc):
            return False
        if sc.fault_type == "volume_spike" or not sc.target_motes:
            return True
        return reading.moteid in sc.target_motes

    def _read_stat_signature(self) -> tuple[int, int] | None:
        try:
            file_stat = self._path.stat()
        except FileNotFoundError:
            return None
        except OSError as exc:
            logger.warning("Unable to stat scenario %s: %s", self._path, exc)
            return self._last_sig
        return (file_stat.st_mtime_ns, file_stat.st_size)

    def _safe_load_scenario(self, sig: tuple[int, int] | None) -> ChaosScenario | None:
        if sig is None:
            return ChaosScenario()
        try:
            return load_scenario(self._path)
        except (OSError, yaml.YAMLError, ValidationError) as exc:
            logger.warning("Ignoring invalid scenario %s: %s", self._path, exc)
            return None

    def _activate_scenario(self, loaded: ChaosScenario) -> None:
        self.scenario = loaded
        self._rng = random.Random(loaded.seed)
        self._window_start = ensure_utc(loaded.start_event_time) if loaded.start_event_time else None
        logger.info(
            "Hot-reloaded scenario %s (enabled=%s, fault=%s)", loaded.scenario_id, loaded.enabled, loaded.fault_type
        )
        _warn_scenario_edge_cases(loaded)

    def _in_window(self, event_utc: datetime) -> bool:
        if self._window_start is None:
            self._window_start = event_utc
        if event_utc < self._window_start:
            return False
        if self.scenario.duration_minutes == 0:
            return True
        return event_utc <= self._window_start + timedelta(minutes=self.scenario.duration_minutes)

    def _scenario_meta(self) -> tuple[str, FaultType, int]:
        return (self.scenario.scenario_id, self.scenario.fault_type, self.scenario.seed)

    def _passthrough(self, reading: SensorReadingContract, send_utc: datetime) -> ChaosBatch:
        return [(str(reading.moteid), encode_reading(reading, send_utc))], []

    def _apply_temperature_shift(
        self,
        reading: SensorReadingContract,
        send_utc: datetime,
        delta: float | None,
    ) -> ChaosBatch:
        if delta is None:
            return self._passthrough(reading, send_utc)
        mutated = reading.model_copy(update={"temperature": reading.temperature + delta})
        entry = _build_truth_entry(
            reading,
            send_utc,
            (
                self.scenario.fault_type,
                {"temperature": reading.temperature},
                {"temperature": mutated.temperature, "delta": round(delta, 6)},
            ),
            self._scenario_meta(),
        )
        return [(str(reading.moteid), encode_reading(mutated, send_utc))], [entry]

    def _apply_dropout(self, reading: SensorReadingContract, send_utc: datetime, _event_utc: datetime) -> ChaosBatch:
        entry = _build_truth_entry(
            reading,
            send_utc,
            ("dropped", {"temperature": reading.temperature, "epoch": reading.epoch}, {}),
            self._scenario_meta(),
        )
        return [], [entry]

    def _apply_corrupt(self, reading: SensorReadingContract, send_utc: datetime, _event_utc: datetime) -> ChaosBatch:
        if self._rng.random() >= _clamp_ratio(self.scenario.magnitude):
            return self._passthrough(reading, send_utc)
        mode = self._rng.choice(CORRUPTION_MODES)
        payload = normalize_reading(reading, send_utc).model_dump(mode="json")
        _corrupt_payload(payload, mode)
        entry = _build_truth_entry(
            reading,
            send_utc,
            ("corrupt", {"moteid": reading.moteid, "temperature": reading.temperature}, {"corruption_mode": mode}),
            self._scenario_meta(),
        )
        return [(MALFORMED_KEY, json.dumps(payload))], [entry]

    def _apply_duplicate(self, reading: SensorReadingContract, send_utc: datetime, _event_utc: datetime) -> ChaosBatch:
        if self._rng.random() >= _clamp_ratio(self.scenario.magnitude):
            return self._passthrough(reading, send_utc)
        encoded = encode_reading(reading, send_utc)
        key = str(reading.moteid)
        entry = _build_truth_entry(
            reading, send_utc, ("duplicate", {"copies": 1}, {"copies": 2}), self._scenario_meta()
        )
        return [(key, encoded), (key, encoded)], [entry]

    def _apply_late_shuffle(
        self, reading: SensorReadingContract, send_utc: datetime, event_utc: datetime
    ) -> ChaosBatch:
        if self._rng.random() >= _clamp_ratio(self.scenario.magnitude):
            return self._passthrough(reading, send_utc)
        delay_minutes = min(self.scenario.duration_minutes or DEFAULT_DELAY_MINUTES, MAX_DELAY_MINUTES)
        max_delay = max(MIN_DELAY_SECONDS, float(delay_minutes) * 60.0)
        delay_seconds = self._rng.uniform(MIN_DELAY_SECONDS, max_delay)
        release_at = event_utc + timedelta(seconds=delay_seconds)
        self._delayed.append((reading, release_at, delay_seconds, self.scenario.scenario_id, self.scenario.seed))
        return [], []

    def _apply_volume_spike(
        self, reading: SensorReadingContract, send_utc: datetime, _event_utc: datetime
    ) -> ChaosBatch:
        multiplier = max(1.0, self.scenario.magnitude)
        entry = _build_truth_entry(
            reading,
            send_utc,
            ("volume_spike", {"speed_multiplier": 1.0}, {"speed_multiplier": multiplier}),
            self._scenario_meta(),
        )
        return [(str(reading.moteid), encode_reading(reading, send_utc))], [entry]

    def _release_delayed(self, due: list[DelayedItem], send_time: datetime, released_at: datetime | None) -> ChaosBatch:
        self._rng.shuffle(due)
        send_utc = ensure_utc(send_time)
        marker = (
            ("released_at_event_time", format_utc_iso(released_at)) if released_at else ("flushed_on_boundary", True)
        )
        messages: list[tuple[str, str]] = []
        truth_entries: list[TruthLogEntry] = []
        for reading, _, delay_seconds, scenario_id, seed in due:
            messages.append((str(reading.moteid), encode_reading(reading, send_utc)))
            mutated: dict[str, object] = {"delay_seconds": round(delay_seconds, 2), marker[0]: marker[1]}
            detail = ("delayed_shuffle", {"event_time": format_utc_iso(reading.event_time)}, mutated)
            truth_entries.append(_build_truth_entry(reading, send_utc, detail, (scenario_id, "late_shuffle", seed)))
        return messages, truth_entries
