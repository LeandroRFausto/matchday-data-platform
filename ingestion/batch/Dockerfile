FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Instala uv para resolução determinística e rápida
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock README.md .python-version ./
COPY contracts ./contracts
COPY ingestion ./ingestion
COPY mlops ./mlops
COPY apps ./apps

RUN uv sync --frozen --no-dev

ENTRYPOINT ["uv", "run", "--no-sync", "python", "-m", "ingestion.batch.main"]
