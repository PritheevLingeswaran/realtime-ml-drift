FROM python:3.11-slim AS build

WORKDIR /build
COPY requirements.lock .
# --require-hashes refuses a package that differs from the one that was tested.
RUN python -m venv /venv \
    && /venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r requirements.lock

FROM python:3.11-slim

ENV PATH=/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN useradd --system --uid 10001 --no-create-home app \
    && install -d -o app -g app data/processed

COPY --from=build /venv /venv
COPY configs ./configs
COPY frontend ./frontend
COPY scripts ./scripts
COPY src ./src

USER 10001
EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
    CMD ["python", "-c", "import os, urllib.request as r; r.urlopen('http://127.0.0.1:' + os.environ.get('API_PORT', '8000') + '/health/live', timeout=4)"]

# State lives in memory, so run one container per stream. See docs/deployment.md.
CMD ["python", "scripts/run_api.py", "--config", "configs/prod.yaml"]
