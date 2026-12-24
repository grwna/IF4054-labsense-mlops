import json
from pathlib import Path
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_compose() -> dict[str, object]:
    return yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))


def test_compose_runtime_services_and_dependencies() -> None:
    compose = _load_compose()
    services = compose["services"]
    assert isinstance(services, dict)
    assert {
        "redpanda",
        "redpanda-console",
        "mlflow",
        "prefect-server",
        "webhook",
        "prometheus",
        "grafana",
        "ingestor",
        "streamer",
    } <= set(services)

    webhook = services["webhook"]
    assert webhook["build"]["dockerfile"] == "Dockerfile"
    assert webhook["image"] == "labsense-runtime:local"
    assert webhook["init"] is True
    assert webhook["command"] == ["labsense-webhook"]
    assert "./runs:/app/runs" in webhook["volumes"]
    assert "healthcheck" in webhook
    assert webhook["develop"]["watch"][0]["action"] == "sync+restart"

    prometheus = services["prometheus"]
    assert prometheus["image"].startswith("prom/prometheus:")
    assert "./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml:ro" in prometheus["volumes"]
    assert "prometheus_data:/prometheus" in prometheus["volumes"]
    assert "healthcheck" in prometheus

    grafana = services["grafana"]
    assert grafana["image"].startswith("grafana/grafana-oss:")
    assert grafana["depends_on"]["prometheus"]["condition"] == "service_healthy"
    assert grafana["environment"]["GF_AUTH_ANONYMOUS_ENABLED"] == "true"
    assert (
        grafana["environment"]["GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH"]
        == "/var/lib/grafana/dashboards/labsense-overview.json"
    )
    assert (
        "./monitoring/grafana/provisioning/datasources:/etc/grafana/provisioning/datasources:ro" in grafana["volumes"]
    )
    assert "./monitoring/grafana/provisioning/dashboards:/etc/grafana/provisioning/dashboards:ro" in grafana["volumes"]
    assert "./monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro" in grafana["volumes"]
    assert "grafana_data:/var/lib/grafana" in grafana["volumes"]
    assert "healthcheck" in grafana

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

    volumes = compose["volumes"]
    assert isinstance(volumes, dict)
    assert {"prometheus_data", "grafana_data"} <= set(volumes)


def test_monitoring_provisioning_configs() -> None:
    prom_cfg = yaml.safe_load((REPO_ROOT / "monitoring" / "prometheus.yml").read_text(encoding="utf-8"))
    jobs = {job["job_name"]: job["static_configs"][0]["targets"] for job in prom_cfg["scrape_configs"]}
    assert jobs == {
        "ingestor": ["ingestor:8001"],
        "predictor": ["predictor:8000"],
        "webhook": ["webhook:8090"],
    }

    ds_cfg = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "grafana" / "provisioning" / "datasources" / "prometheus.yml").read_text(
            encoding="utf-8"
        )
    )
    ds = ds_cfg["datasources"][0]
    assert ds["uid"] == "prometheus" and ds["type"] == "prometheus" and ds["url"] == "http://prometheus:9090"

    dash_prov = yaml.safe_load(
        (REPO_ROOT / "monitoring" / "grafana" / "provisioning" / "dashboards" / "dashboards.yml").read_text(
            encoding="utf-8"
        )
    )
    assert dash_prov["providers"][0]["options"]["path"] == "/var/lib/grafana/dashboards"

    dashboard = json.loads(
        (REPO_ROOT / "monitoring" / "grafana" / "dashboards" / "labsense-overview.json").read_text(encoding="utf-8")
    )
    assert dashboard["uid"] == "labsense-overview"
    assert dashboard["title"] == "LabSense Operational Metrics"
    panel_exprs = [t["expr"] for p in dashboard["panels"] for t in p.get("targets", [])]
    assert any("labsense_ingest_valid_total" in expr for expr in panel_exprs)
    assert any("labsense_ingest_dlq_total" in expr for expr in panel_exprs)
    assert any("labsense_drift_psi" in expr for expr in panel_exprs)
    assert any("labsense_webhook_recent_fault_alert" in expr for expr in panel_exprs)
    assert any("labsense_webhook_recent_pipeline_alert" in expr for expr in panel_exprs)
    for panel in dashboard["panels"]:
        assert panel["datasource"]["uid"] == "prometheus"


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
