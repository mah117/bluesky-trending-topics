# Producer / recorder / replayer / bench tooling image.
FROM python:3.12-slim-bookworm
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv
ENV PATH=/opt/venv/bin:$PATH UV_PROJECT_ENVIRONMENT=/opt/venv PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends tini procps && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY ingest ./ingest
COPY streaming ./streaming
RUN uv sync --frozen --no-dev
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "ingest.producer"]
