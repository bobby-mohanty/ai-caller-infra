FROM python:3.12-slim-bookworm AS builder
ENV PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements/base.txt ./requirements/
RUN pip install --prefix=/install -r requirements/base.txt \
    && pip install --prefix=/install websockets==12.0

FROM python:3.12-slim-bookworm AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONFAULTHANDLER=1
RUN apt-get update && apt-get install -y --no-install-recommends tini ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /install /usr/local
WORKDIR /app
COPY shared/ ./shared/
COPY services/audio_bridge/ ./services/audio_bridge/
RUN groupadd -r appuser && useradd -r -g appuser appuser
USER appuser
# WS port 8084 + healthz port 8085
EXPOSE 8084 8085
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "services.audio_bridge.main"]
