FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8080

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock README.md .python-version ./
COPY contracts ./contracts
COPY ingestion ./ingestion
COPY mlops ./mlops
COPY apps ./apps

RUN uv sync --frozen --no-dev --extra apps

EXPOSE 8080

CMD ["uv", "run", "--no-sync", "streamlit", "run", "apps/dashboard/app.py", "--server.port=8080", "--server.address=0.0.0.0", "--server.headless=true"]
