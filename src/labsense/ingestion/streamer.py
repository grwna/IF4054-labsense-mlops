from pathlib import Path
import yaml
from labsense.contracts import ChaosScenario


def load_scenario(path: Path) -> ChaosScenario:
    if not path.exists():
        return ChaosScenario()
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    return ChaosScenario.model_validate(data)


def run_streamer(
    dataset_path: Path,
    scenario_path: Path,
    truth_log_path: Path,
    bootstrap_servers: str = "localhost:19092",
    topic: str = "sensor-raw",
    speed_factor: float = 60.0,
    seed: int | None = None,
) -> None:
    raise NotImplementedError
