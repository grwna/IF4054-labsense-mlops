# LabSense

Automated DataOps–MLOps platform for environmental sensor fault detection on the Intel Berkeley Research Lab dataset (54 Mica2Dot sensors).

## Quick Start

Start the full local stack from a clean state:

```bash
docker compose up -d --build
```

Exposed local services:
- **Redpanda Broker**: `localhost:19092` (Kafka-compatible API)
- **Redpanda Console**: `http://localhost:8080`
- **MLflow Tracking & Registry**: `http://localhost:5000`
- **Prefect 3 Server UI**: `http://localhost:4200`
- **Ingestor Prometheus Metrics**: `http://localhost:8001/metrics`
- **Webhook Alert Receiver & Metrics**: `http://localhost:8090/health` (`/alerts`, `/pipeline-alerts`, `/metrics`)
- **Prometheus UI**: `http://localhost:9090`
- **Grafana Operational Dashboard**: `http://localhost:3000`

Stop and clean volumes:

```bash
docker compose down -v
```

## Developer Setup

```bash
uv sync --locked
uv run pytest -v
uv run ruff check . && uv run ruff format --check . && uv run ty check
```

Optional shortcuts via `just` (`just sync`, `just check`, `just test`, `just up`, `just watch`, `just down`).

Run services locally via project scripts:

```bash
uv run uvicorn labsense.mlops.serving:app --port 8000 --reload
uv run labsense-webhook
```

## Dataset Workflow

The raw dataset file (`data_shared.txt`, ~129 MB) is intentionally excluded from Git (`data/raw_source/` is gitignored). Sensor coordinates (`data/mote_locs.txt`) and small sample fixtures (`data/samples/`) are included in the repository so every component can be developed and tested immediately.

### Running Locally Against the Full Dataset

1. Place the raw `data_shared.txt` file into `data/raw_source/data_shared.txt` (or set `LABSENSE_SOURCE_DATA` to your local path).
2. Generate the chronological splits into `data/splits/`:
   - `data/splits/train.parquet` (`2004-02-28` – `2004-03-11`)
   - `data/splits/canary.parquet` (`2004-03-12` – `2004-03-15`)
   - `data/splits/stream.txt.gz` (`2004-03-16` – `2004-03-23`, pre-sorted raw lines preserving corrupt rows)
3. Once generated, `data/splits/` is tracked in Git (~20–25 MB compressed total) so cloning the repository and running `docker compose up -d` works out of the box without manual dataset copying.

### Sample Fixtures (Available Immediately)

- `data/mote_locs.txt`: Coordinates `(x, y)` for sensors `1–54`.
- `data/samples/sample_raw.jsonl`: 50 valid readings plus 3 malformed records from `data_shared.txt` for ingestion and quality-gate testing.
- `data/samples/sample_features.csv`: 20 five-minute feature windows matching `FeatureWindowRow` for offline model development.

## Repository Layout

```text
labsense/
├── Dockerfile                    # Multi-stage uv runtime image (Python 3.12)
├── docker-compose.yml            # One-command stack (infra + webhook, ingestor, streamer)
├── pyproject.toml                # Package metadata, scripts, uv/ruff/ty/pytest config
├── uv.lock                       # Locked cross-platform dependencies
├── justfile                      # Optional cross-platform dev task shortcuts
├── scenarios/active.yaml         # Hot-reloadable chaos injection config
├── monitoring/                   # Prometheus scrape config & provisioned Grafana dashboard
├── feature_repo/                 # Feast local store configuration and definitions
├── data/
│   ├── mote_locs.txt             # Sensor spatial coordinates
│   ├── samples/                  # Ready-to-use raw and feature fixtures
│   └── splits/                   # Chronological compressed splits (committed once built)
├── docs/adr/                     # Architecture Decision Records (1 per component)
├── src/labsense/
│   ├── contracts/                # Frozen shared data and API schemas
│   │   ├── data_contract.py      # SensorReadingContract, build_event_id(), DLQEnvelope
│   │   ├── feature_schema.py     # FeatureWindowRow, feature lists, neighbor constants
│   │   ├── serving_contract.py   # Predict API and fault/pipeline alert payloads
│   │   └── scenario_schema.py    # ChaosScenario and TruthLogEntry
│   ├── ingestion/                # Streamer, ingestor, DLQ routing, webhook receiver
│   ├── dataops/                  # Splitter, quality gate, features, Feast & Prefect adapters, drift
│   └── mlops/                    # Trainer, MLflow registry, serving API, alerting, retrain loop
└── tests/
    └── test_contracts.py         # Contract and stub endpoint smoke tests
```

## Module Ownership & Integration Boundaries

| Subsystem | Package / Directory | Shared Contracts Used | Target Chaos Cases |
| :--- | :--- | :--- | :--- |
| **Ingestion & Runtime** | `src/labsense/ingestion/`, `docker-compose.yml`, `scenarios/` | `data_contract`, `serving_contract`, `scenario_schema` | `C07` (injection), `C09` (injection) |
| **DataOps & Features** | `src/labsense/dataops/`, `feature_repo/` | `data_contract`, `feature_schema`, `serving_contract` | `C08`, `C11` |
| **MLOps & Serving** | `src/labsense/mlops/` | `feature_schema`, `serving_contract`, `scenario_schema` | `C03`, `C05` |

### Contribution Rules

- Treat `src/labsense/contracts/` as **frozen**; propose schema changes via a dedicated merge request agreed upon across subsystems.
- Keep Feast (`dataops/feature_store.py`) and Prefect (`dataops/orchestrator.py`) behind their respective `Protocol` adapter interfaces so orchestration and feature backends remain swappable.
- Run `pytest` and `docker compose config --quiet` before opening a merge request.

## Deliverables

- **Architecture Decision Records**: [docs/adr/](docs/adr/README.md)
- **Report**: *(link pending)*
- **Demo Video**: *(link pending)*
