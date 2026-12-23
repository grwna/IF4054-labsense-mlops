set windows-shell := ["powershell.exe", "-NoLogo", "-Command"]

sync:
    uv sync --locked

fmt:
    uv run ruff check --fix .
    uv run ruff format .

check:
    uv run ruff check .
    uv run ruff format --check .
    uv run ty check

test:
    uv run pytest -v

up:
    docker compose up -d --build

watch:
    docker compose watch

down:
    docker compose down

clean:
    docker compose down -v
