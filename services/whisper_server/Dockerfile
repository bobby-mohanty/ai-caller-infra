# Whisper STT GPU server — uses faster-whisper with CTranslate2
# Requires nvidia-docker runtime and CUDA 12.x base

FROM nvidia/cuda:12.4.1-cudnn9-runtime-ubuntu22.04 AS base

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3.12 python3.12-dev python3-pip libsndfile1 libgomp1 tini ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.12 1 \
    && update-alternatives --install /usr/bin/python python /usr/bin/python3.12 1

WORKDIR /app

COPY requirements/whisper_server.txt ./requirements/
RUN pip install -r requirements/whisper_server.txt

# Pre-download the model at build time so pods start instantly
ARG WHISPER_MODEL_SIZE=medium
ENV MODEL_SIZE=${WHISPER_MODEL_SIZE}
RUN python -c "from faster_whisper import WhisperModel; WhisperModel('${WHISPER_MODEL_SIZE}', device='cpu', compute_type='int8')"

COPY shared/ ./shared/
COPY services/whisper_server/ ./services/whisper_server/

RUN groupadd -r appuser && useradd -r -g appuser appuser
USER appuser

EXPOSE 8000

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "services.whisper_server.main"]
