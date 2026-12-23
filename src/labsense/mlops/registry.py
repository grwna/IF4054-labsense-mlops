from typing import Any


def register_candidate(run_id: str, model_name: str = "labsense-fault-detector") -> str:
    _ = (run_id, model_name)
    raise NotImplementedError


def promote_to_production(version: str, model_name: str = "labsense-fault-detector") -> None:
    _ = (version, model_name)
    raise NotImplementedError


def rollback_to_archived(model_name: str = "labsense-fault-detector") -> str:
    _ = model_name
    raise NotImplementedError


def load_production_model(model_name: str = "labsense-fault-detector") -> Any:
    _ = model_name
    raise NotImplementedError
