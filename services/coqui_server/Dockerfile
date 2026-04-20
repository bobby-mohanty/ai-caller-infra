# Coqui TTS GPU server
FROM nvidia/cuda:12.4.1-cudnn9-runtime-ubuntu22.04 AS base

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3.12 python3.12-dev python3-pip libsndfile1 libgomp1 \
    espeak-ng tini \
    && rm -rf /var/lib/apt/lists/* \
    && update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.12 1 \
    && update-alternatives --install /usr/bin/python python /usr/bin/python3.12 1

WORKDIR /app

COPY requirements/coqui_server.txt ./requirements/
RUN pip install -r requirements/coqui_server.txt

# Pre-download the VITS model at build time
ARG TTS_MODEL=tts_models/en/ljspeech/vits
ENV TTS_MODEL=${TTS_MODEL}
RUN python -c "from TTS.api import TTS; TTS('${TTS_MODEL}', gpu=False)"

COPY shared/ ./shared/
COPY services/coqui_server/ ./services/coqui_server/

RUN groupadd -r appuser && useradd -r -g appuser appuser
USER appuser

EXPOSE 5002

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "services.coqui_server.main"]
