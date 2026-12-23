from pathlib import Path
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_compose() -> dict[str, object]:
    return yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))


def test_compose_runtime_services_and_dependencies() -> None:
    compose = _load_compose()
    services = compose["services"]
    assert isinstance(services, dict)
    assert {"redpanda", "redpanda-console", "mlflow", "prefect-server", "webhook", "ingestor", "streamer"} <= set(
        services
    )

    webhook = services["webhook"]
    assert webhook["build"]["dockerfile"] == "Dockerfile"
    assert webhook["image"] == "labsense-runtime:local"
    assert webhook["init"] is True
    assert webhook["command"] == ["labsense-webhook"]
    assert webhook["environment"]["INGESTOR_METRICS_URL"] == "http://ingestor:8001/metrics"
    assert "./runs:/app/runs" in webhook["volumes"]
    assert "healthcheck" in webhook
    assert webhook["develop"]["watch"][0]["action"] == "sync+restart"

    ingestor = services["ingestor"]
    assert "build" not in ingestor
    assert ingestor["image"] == "labsense-runtime:local"
    assert ingestor["pull_policy"] == "never"
    assert ingestor["init"] is True
    assert ingestor["command"] == ["labsense-ingestor"]
    assert ingestor["depends_on"]["redpanda"]["condition"] == "service_healthy"
    assert ingestor["environment"]["KAFKA_BOOTSTRAP_SERVERS"] == "redpanda:9092"
    assert "./data:/app/data" in ingestor["volumes"]
    assert "healthcheck" in ingestor

    streamer = services["streamer"]
    assert "build" not in streamer
    assert streamer["image"] == "labsense-runtime:local"
    assert streamer["pull_policy"] == "never"
    assert streamer["restart"] == "on-failure"
    assert streamer["command"] == ["labsense-streamer"]
    assert streamer["depends_on"]["redpanda"]["condition"] == "service_healthy"
    assert streamer["depends_on"]["ingestor"]["condition"] == "service_healthy"
    assert streamer["environment"]["KAFKA_BOOTSTRAP_SERVERS"] == "redpanda:9092"
    assert "./data:/app/data:ro" in streamer["volumes"]
    assert "./scenarios:/app/scenarios:ro" in streamer["volumes"]
    assert "./runs:/app/runs" in streamer["volumes"]


def test_dockerfile_uv_lock_and_dockerignore_contract() -> None:
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM python:3.12-slim-bookworm AS builder" in dockerfile
    assert "FROM python:3.12-slim-bookworm AS runtime" in dockerfile
    assert "COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /bin/uv" in dockerfile
    assert "UV_COMPILE_BYTECODE=1" in dockerfile
    assert "UV_LINK_MODE=copy" in dockerfile
    assert "uv sync --locked --no-dev --no-install-project" in dockerfile
    assert "COPY --from=builder --chown=labsense:labsense /app/.venv /app/.venv" in dockerfile
    assert "USER labsense" in dockerfile
    assert 'CMD ["labsense-webhook"]' in dockerfile

    assert (REPO_ROOT / "uv.lock").is_file()
    assert (REPO_ROOT / ".python-version").read_text(encoding="utf-8").strip() == "3.12"
    assert not (REPO_ROOT / "requirements.txt").exists()

    ignored = {
        line.strip() for line in (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines() if line.strip()
    }
    assert {".git", ".env", ".env.*", ".venv", "data", "runs"} <= ignored
