FROM python:3.12-slim

ARG INSTALL_EXTRAS=""

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    HOST=0.0.0.0 \
    PORT=8080 \
    DATA_DIR=/app/data \
    DATABASE_PATH=/app/data/sync_state.db \
    LOG_FORMAT=json

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src

# Pass `--build-arg INSTALL_EXTRAS=gcp` when deploying to Cloud Run Free Tier with Firestore
RUN pip install --upgrade pip && \
    if [ -n "$INSTALL_EXTRAS" ]; then pip install ".[$INSTALL_EXTRAS]"; else pip install .; fi

RUN mkdir -p /app/data && useradd --create-home --shell /bin/bash appuser && chown -R appuser:appuser /app
USER appuser

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=3)"

CMD ["woo-ebay-sync", "serve"]
