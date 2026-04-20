FROM python:3.12-slim-bookworm AS builder
ENV PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements/intent.txt ./requirements/
RUN pip install --prefix=/install -r requirements/intent.txt

FROM python:3.12-slim-bookworm AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONFAULTHANDLER=1
RUN apt-get update && apt-get install -y --no-install-recommends tini ca-certificates libgomp1 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /install /usr/local
WORKDIR /app
COPY shared/ ./shared/
COPY services/intent_detection/ ./services/intent_detection/
RUN groupadd -r appuser && useradd -r -g appuser appuser
USER appuser
EXPOSE 8007
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "services.intent_detection.main"]
