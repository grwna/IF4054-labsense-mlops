from collections.abc import Iterator
from pathlib import Path
import pytest
from labsense.ingestion import webhook


@pytest.fixture(autouse=True)
def _isolate_default_webhook_app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("WEBHOOK_RUNS_DIR", str(tmp_path / "webhook_runs"))
    webhook.app.state.reset()
    yield
    webhook.app.state.reset()
