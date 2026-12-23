FROM python:3.12-slim-bookworm AS builder

COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0 \
    UV_NO_DEV=1

WORKDIR /app

RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --no-dev --no-install-project

COPY pyproject.toml uv.lock ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev

FROM python:3.12-slim-bookworm AS runtime

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

RUN groupadd --gid 1000 labsense \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/sh labsense \
    && mkdir -p /app/data /app/runs /app/scenarios \
    && chown -R labsense:labsense /app

COPY --from=builder --chown=labsense:labsense /app/.venv /app/.venv
COPY --from=builder --chown=labsense:labsense /app/src /app/src
COPY --from=builder --chown=labsense:labsense /app/pyproject.toml /app/pyproject.toml

USER labsense

CMD ["labsense-webhook"]
