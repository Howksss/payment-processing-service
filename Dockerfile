# --- Base stage: install all dependencies ---
FROM python:3.12-slim AS base

RUN adduser --disabled-password --no-create-home appuser

WORKDIR /app

# Layer cache: copy dependency file first, install deps with stub dirs
COPY pyproject.toml .
RUN mkdir -p app api consumer
RUN pip install --no-cache-dir .

# Copy actual source code
COPY app/ app/
COPY api/ api/
COPY consumer/ consumer/
COPY alembic/ alembic/
COPY alembic.ini .

# Reinstall with real source so package is properly installed
RUN pip install --no-cache-dir .

USER appuser

# --- API target ---
FROM base AS api
COPY --chmod=755 entrypoint-api.sh /entrypoint-api.sh
EXPOSE 8000
ENTRYPOINT ["/entrypoint-api.sh"]

# --- Consumer target ---
FROM base AS consumer
CMD ["faststream", "run", "consumer.main:app"]
