# AI Caller Infra

Production-grade AI voice calling platform capable of 10,000 concurrent outbound calls. Built for secure banking environments with full PII masking, HashiCorp Vault secrets management, and automated STT/LLM/TTS fallback chains.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Repository Structure](#repository-structure)
3. [Services](#services)
4. [Kafka Topics & Data Contracts](#kafka-topics--data-contracts)
5. [Security Model](#security-model)
6. [Prerequisites](#prerequisites)
7. [Local Development (Docker Compose)](#local-development-docker-compose)
8. [Minikube Deployment](#minikube-deployment)
9. [On-Premises Bare-Metal Deployment (Rancher / RKE2)](#on-premises-bare-metal-deployment-rancher--rke2)
10. [Database Migrations](#database-migrations)
11. [Configuration Reference](#configuration-reference)
12. [Observability](#observability)
13. [Troubleshooting](#troubleshooting)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          OUTBOUND CALL FLOW                                 │
│                                                                             │
│  Postgres ──► Scheduler ──► call.schedule ──► Dispatcher                   │
│                                                     │                       │
│                                              ESL (port 8021)                │
│                                                     │                       │
│                                          ┌──────────▼──────────┐           │
│                                          │   FreeSWITCH Cluster │           │
│                                          │  (StatefulSet, host  │           │
│                                          │   network, SIP/RTP)  │           │
│                                          └──────────┬──────────┘           │
│                                                     │                       │
│                                        mod_audio_fork (WebSocket)           │
│                                                     │                       │
│                                          ┌──────────▼──────────┐           │
│                                          │    Audio Bridge      │           │
│                                          │  (ws://bridge:8084)  │           │
│                                          └──────┬──────────┬───┘           │
│                                                 │          │                │
│                              call.audio.stream.in    call.audio.stream.out  │
│                                                 │          ▲                │
│                                    ┌────────────▼──┐       │                │
│                         ┌──────────┤  STT Service  │       │                │
│                         │          │ Google / Whisper       │                │
│                         │          └───────────────┘       │                │
│                         │ call.transcription.final         │                │
│                         │                                  │                │
│                ┌────────▼──────────┐                       │                │
│                │ Intent Detection  │                       │                │
│                │ Regex → NLI Model │                       │                │
│                └────────┬──────────┘                       │                │
│                         │ call.intent                      │                │
│                         │                                  │                │
│                ┌────────▼──────────────────┐              │                │
│                │    LLM Orchestrator        │              │                │
│                │  YES/NO → direct TTS       │              │                │
│                │  QUESTION → Gemini/vLLM    │              │                │
│                │  (fetches RAG context)     │              │                │
│                └────────┬──────────────────┘              │                │
│                         │ call.tts.output                  │                │
│                         │                                  │                │
│                ┌────────▼──────────┐                       │                │
│                │   TTS Service     ├───────────────────────┘                │
│                │  Google / Coqui   │  call.audio.stream.out                 │
│                └───────────────────┘                                        │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Control Plane                                                       │   │
│  │  Admission Controller (Redis token bucket) ── 10K global cap        │   │
│  │  Traffic Controller   (p95 latency monitor) ── toggles Redis flags  │   │
│  │  Conversation State   (Redis session store) ── all services read    │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Fallback Chain

```
STT:   Google Speech-to-Text  ──(p95 > 1200ms or error rate > 5%)──►  Whisper (GPU)
LLM:   Gemini API             ──(timeout / error)───────────────────►  vLLM Mistral (GPU)
TTS:   Google Text-to-Speech  ──(degraded flag active)──────────────►  Coqui TTS (GPU)
```

The Traffic Controller monitors STT p95 latency every 5 seconds and writes a Redis flag (`global:stt_fallback_active`). All STT and TTS workers read this flag before each synthesis call — no restarts required.

---

## Repository Structure

```
AI-Caller-Infra/
├── shared/                          # Shared library — imported by all services
│   ├── schemas/                     # Pydantic V2 Kafka event schemas
│   │   ├── base.py                  # BaseEvent: trace_id, call_session_id, timestamp
│   │   ├── call_schedule.py         # call.schedule topic
│   │   ├── call_lifecycle.py        # call.initiated / call.failed
│   │   ├── audio_stream.py          # call.audio.stream.in / .out
│   │   ├── transcription.py         # call.transcription.partial / .final
│   │   ├── intent.py                # call.intent (IntentEnum)
│   │   ├── llm.py                   # call.llm.request / .response
│   │   ├── tts.py                   # call.tts.output
│   │   └── audit.py                 # call.audit.log
│   ├── utils/
│   │   ├── kafka.py                 # Async producer + consumer + DLQ routing
│   │   ├── pii_masker.py            # Regex PII masking (phone, email, SSN, card)
│   │   └── logging.py               # Structured JSON logger (structlog)
│   └── vault/
│       └── client.py                # Async hvac Vault client with TTL cache
│
├── services/
│   ├── scheduler/                   # Polls Postgres → emits call.schedule
│   ├── dispatcher/                  # ESL pool → FreeSWITCH originate
│   ├── conversation_state/          # Redis session store + REST API
│   ├── traffic_controller/          # Latency monitor → Redis flag toggle
│   ├── admission_controller/        # Redis Lua token bucket (10K global cap)
│   ├── stt/                         # Google STT primary + Whisper fallback
│   ├── intent_detection/            # Regex heuristic → zero-shot NLI classifier
│   ├── rag/                         # Qdrant vector search + sentence-transformer
│   ├── llm_orchestrator/            # Gemini primary → vLLM fallback; branch logic
│   ├── tts/                         # Google TTS primary + Coqui fallback
│   ├── audio_bridge/                # WebSocket ↔ Kafka bridge (mod_audio_fork)
│   ├── whisper_server/              # GPU faster-whisper inference server
│   └── coqui_server/                # GPU Coqui VITS TTS inference server
│
├── freeswitch/
│   ├── Dockerfile                   # Multi-stage FreeSWITCH build
│   ├── modules.conf                 # Compile-time module selection
│   └── conf/
│       ├── dialplan/                # campaign-outbound.xml (audio_fork wiring)
│       ├── sip_profiles/            # outbound-campaign.xml (2 SIP gateways)
│       └── autoload_configs/        # event_socket.conf.xml, modules.conf.xml
│
├── infra/
│   ├── helm/ai-caller/              # Helm chart (Chart.yaml, values.yaml, templates/)
│   ├── keda/                        # KEDA ScaledObject manifests (5 consumer groups)
│   └── terraform/                   # Rancher2 cluster + GPU node pool + Helm release
│
├── tests/
│   ├── unit/                        # Schema, PII, intent, admission, state store tests
│   └── integration/                 # Full call flow tests (fakeredis, mock Kafka)
│
├── requirements/                    # Per-service pip requirements
├── docker-compose.local.yml         # Full local dev stack (Redpanda, Redis, PG, Qdrant)
├── pyproject.toml                   # mypy + ruff config
├── pytest.ini
└── .github/workflows/ci.yml        # Lint → unit → integration → Docker build → Helm lint
```

---

## Services

| Service | Port | Scale Target | Description |
|---------|------|-------------|-------------|
| **Scheduler** | 8001 | 2 replicas | Polls `scheduled_calls` table every 2s using `SELECT ... FOR UPDATE SKIP LOCKED`. Emits batches of 500 to `call.schedule`. |
| **Dispatcher** | 8002 | KEDA (lag-based) | Consumes `call.schedule`. Acquires admission slot. Resolves phone token from Vault. Connects to FreeSWITCH ESL pool and originates calls. |
| **Conversation State** | 8003 | 3 replicas | Redis-backed session store. Tracks transcript buffer (last 20 utterances), conversation stage, intent history, and global routing flags. REST API for inter-service reads. |
| **Traffic Controller** | 8004 | 2 replicas | Reads STT latency samples from Redis every 5s. Activates `stt_fallback_active` flag when p95 > 1200ms. Activates `degraded_mode` when p95 > 1800ms. Auto-restores after 5 consecutive healthy checks. |
| **Admission Controller** | 8005 | 2 replicas | Atomic Lua scripts enforce a global 10,000-call cap and per-cluster 2,500-call cap. Dispatcher calls `/v1/admission/acquire` before originating each call. |
| **STT** | 8006 | KEDA (lag-based) | Buffers 300–500ms audio chunks. Routes to Google Speech-to-Text (streaming gRPC) or Whisper HTTP API based on Redis flag. Emits partial + final transcription events. Records latency to Redis for Traffic Controller. |
| **Intent Detection** | 8007 | KEDA (lag-based) | Two-tier classifier: regex heuristics (sub-ms, no GPU) → zero-shot NLI (`cross-encoder/nli-MiniLM2-L6-H768`) for ambiguous utterances. |
| **RAG** | 8008 | 3 replicas | Qdrant async client with sentence-transformer embeddings (`all-MiniLM-L6-v2`). Returns top-5 chunks for LLM context. PII-masks queries before embedding. |
| **LLM Orchestrator** | 8009 | KEDA (lag-based) | YES/NO/CALLBACK intents → deterministic scripted responses (zero LLM cost). QUESTION/ESCALATION → fetches RAG context → Gemini API → vLLM Mistral fallback. |
| **TTS** | 8010 | KEDA (lag-based) | Google TTS streaming → chunks to `call.audio.stream.out`. Falls back to Coqui when `stt_fallback_active` is set. |
| **Audio Bridge** | 8084 | 10 replicas | WebSocket server. Receives raw RTP PCM from `mod_audio_fork`, writes to Kafka. Reads synthesised audio from Kafka and streams back to FreeSWITCH. |
| **Whisper Server** | 8000 (internal) | 2 GPU replicas | `faster-whisper` (CTranslate2 backend). Exposed as POST `/transcribe`. Model pre-downloaded at image build time. |
| **Coqui Server** | 5002 (internal) | 2 GPU replicas | Coqui VITS model. Exposed as GET `/api/tts?text=`. Compatible with existing TTS client interface. |

---

## Kafka Topics & Data Contracts

All events extend `BaseEvent` which enforces `trace_id` (UUID4), `call_session_id` (UUID4), and `timestamp` (UTC ISO-8601) on every message. Every topic has a sibling DLQ topic suffixed `.dlq`.

| Topic | Schema | Partitions | Producer | Consumer |
|-------|--------|-----------|----------|----------|
| `call.schedule` | `CallScheduleEvent` | 12 | Scheduler | Dispatcher |
| `call.initiated` | `CallInitiatedEvent` | 12 | Dispatcher | Audit, State |
| `call.failed` | `CallFailedEvent` | 12 | Dispatcher | Scheduler (retry) |
| `call.audio.stream.in` | `AudioStreamInEvent` | 12 | Audio Bridge | STT |
| `call.audio.stream.out` | `AudioStreamOutEvent` | 12 | TTS | Audio Bridge |
| `call.transcription.partial` | `TranscriptionPartialEvent` | 12 | STT | (display only) |
| `call.transcription.final` | `TranscriptionFinalEvent` | 12 | STT | Intent Detection |
| `call.intent` | `CallIntentEvent` | 12 | Intent Detection | LLM Orchestrator |
| `call.llm.request` | `LLMRequestEvent` | 12 | LLM Orchestrator | LLM Orchestrator |
| `call.llm.response` | `LLMResponseEvent` | 12 | LLM Orchestrator | Audit |
| `call.tts.output` | `TTSOutputEvent` | 12 | LLM Orchestrator | TTS |
| `call.audit.log` | `AuditLogEvent` | 6 | All services | Audit sink |

---

## Security Model

- **No PII in Kafka or logs.** The `pii_masker.py` utility strips phone numbers, email addresses, SSNs, and credit card numbers from all transcripts before they are written to any Kafka topic or log stream.
- **Phone number tokens.** The `call.schedule` event carries a `phone_number_token`. The Dispatcher resolves this to an E.164 number via HashiCorp Vault at call-time only. The number is never stored in Kafka.
- **Vault AppRole auth.** Every service pod authenticates to Vault using a role-id + secret-id injected as a Kubernetes Secret. Secrets are cached in-process for 5 minutes (configurable).
- **SIP credentials.** Injected into FreeSWITCH config at pod start by an init container that reads from a Kubernetes Secret (`freeswitch-secrets`) populated from Vault.
- **Non-root containers.** Every Dockerfile creates a dedicated `appuser` and drops privileges before the entrypoint.
- **Idempotent consumers.** All Kafka consumers use `enable.auto.commit=false` and commit offsets only after successful processing. Failed messages are routed to DLQ topics.

---

## Prerequisites

### All environments

| Tool | Minimum Version |
|------|----------------|
| Python | 3.12 |
| Docker | 25.x |
| Docker Compose | v2.24 |
| kubectl | 1.29 |
| Helm | 3.15 |
| Terraform | 1.7 |

### Local dev only
| Tool | Notes |
|------|-------|
| Minikube | 1.33+ |

### Bare-metal only
| Tool | Notes |
|------|-------|
| Rancher | 2.8+ |
| RKE2 | v1.29+ |
| NVIDIA drivers | 535+ (on GPU nodes) |
| nvidia-container-toolkit | On every GPU node |
| HashiCorp Vault | 1.17+ (external, HA) |

---

## Local Development (Docker Compose)

The local stack uses **Redpanda** (a single-binary Kafka-compatible broker) instead of a full Kafka cluster. No cloud credentials are required. Vault runs in dev mode (insecure, non-production).

### Step 1 — Clone and configure

```bash
git clone https://github.com/your-org/ai-caller-infra.git
cd ai-caller-infra
```

Copy and edit the environment file:

```bash
cp .env.example .env
# Edit .env — at minimum set GEMINI_API_KEY
```

> For local dev, Google STT and Google TTS calls will fail unless you have a service account. The traffic controller will detect the failures and flip to Whisper + Coqui fallbacks automatically. To test the full Google path, set `GOOGLE_APPLICATION_CREDENTIALS` to a valid service account JSON path.

### Step 2 — Install Python dev dependencies

```bash
python3.12 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements/dev.txt
```

### Step 3 — Run the test suite first

```bash
pytest tests/unit/ -v
pytest tests/integration/ -v
```

All tests should pass with zero external dependencies (fakeredis + mocks).

### Step 4 — Start the full local stack

```bash
docker compose -f docker-compose.local.yml up -d
```

This starts (in dependency order):

1. **Redpanda** — Kafka-compatible broker on port 9092
2. **Redis** — port 6379
3. **PostgreSQL** — port 5432 (`aicaller`/`aicaller`/`aicaller`)
4. **Qdrant** — port 6333
5. **Vault** (dev mode) — port 8200, root token `local-root-token`
6. **topic-init** — one-shot container that creates all Kafka topics + DLQs
7. All 10 Python microservices

### Step 5 — Run database migrations

```bash
export SQLALCHEMY_URL=postgresql+asyncpg://aicaller:aicaller@localhost:5432/aicaller
alembic -c services/scheduler/alembic.ini upgrade head
```

### Step 6 — Seed Vault with local dev secrets

```bash
export VAULT_ADDR=http://localhost:8200
export VAULT_TOKEN=local-root-token

# Enable KV v2
vault secrets enable -path=secret kv-v2

# Database DSN
vault kv put secret/database/scheduler dsn="postgresql+asyncpg://aicaller:aicaller@postgres:5432/aicaller"

# Gemini API key
vault kv put secret/llm/gemini api_key="YOUR_GEMINI_API_KEY"

# Example phone token (for manual testing)
vault kv put secret/calls/tokens/test-token-001 e164="+15550001234"
vault kv put secret/calls/caller_ids/default number="+18005551000"

# AppRole (already wired in docker-compose via env vars)
vault auth enable approle
vault write auth/approle/role/ai-caller \
  token_policies="default" \
  token_ttl=1h \
  token_max_ttl=4h
```

### Step 7 — Verify services are healthy

```bash
# Check all service health endpoints
for port in 8001 8002 8003 8004 8005 8006 8007 8008 8009 8010 8084; do
  echo -n "Port $port: "
  curl -sf http://localhost:$port/healthz && echo OK || echo FAIL
done

# Open Redpanda Console to inspect Kafka topics
open http://localhost:8080
```

### Step 8 — Submit a test call

```bash
# Insert a test scheduled call directly into Postgres
psql postgresql://aicaller:aicaller@localhost:5432/aicaller <<SQL
INSERT INTO scheduled_calls (
  call_session_id, batch_id, campaign_id, customer_id,
  phone_number_token, cluster_mapping, priority, status,
  scheduled_at
) VALUES (
  gen_random_uuid()::text,
  'batch-local-001',
  'camp-local-001',
  'cust-token-test-001',
  'test-token-001',
  'fs-cluster-local',
  2,
  'pending',
  NOW()
);
SQL
```

The Scheduler will pick this up within 2 seconds and emit to `call.schedule`. Watch the Redpanda Console at `http://localhost:8080` to trace the event through all topics.

### Useful local commands

```bash
# View logs for a specific service
docker compose -f docker-compose.local.yml logs -f stt

# Restart one service after a code change
docker compose -f docker-compose.local.yml up -d --build stt

# Stop everything and remove volumes
docker compose -f docker-compose.local.yml down -v

# Inspect Redis flags
redis-cli -p 6379 GET global:stt_fallback_active
redis-cli -p 6379 GET global:degraded_mode_active

# Check active call count
redis-cli -p 6379 GET admission:global:active_calls
```

---

## Minikube Deployment

This deploys the full Helm chart on a local Minikube cluster. GPU services (Whisper, vLLM, Coqui) are disabled because Minikube cannot schedule GPU workloads without a physical GPU pass-through.

### Step 1 — Start Minikube

```bash
minikube start \
  --cpus=8 \
  --memory=16384 \
  --disk-size=60g \
  --driver=docker \
  --kubernetes-version=v1.29.4

# Enable addons needed for this stack
minikube addons enable ingress
minikube addons enable metrics-server

# Verify
kubectl get nodes
```

### Step 2 — Install infrastructure dependencies

```bash
# Add Helm repos
helm repo add kedacore   https://kedacore.github.io/charts
helm repo add bitnami    https://charts.bitnami.com/bitnami
helm repo add hashicorp  https://helm.releases.hashicorp.com
helm repo update

# Create namespace
kubectl create namespace ai-caller

# Install KEDA
helm install keda kedacore/keda \
  --namespace keda \
  --create-namespace \
  --version 2.14.0 \
  --wait

# Install Redpanda (lightweight Kafka for Minikube)
helm install redpanda bitnami/kafka \
  --namespace ai-caller \
  --set replicaCount=1 \
  --set zookeeper.enabled=false \
  --set kraft.enabled=true \
  --wait

# Install Redis
helm install redis bitnami/redis \
  --namespace ai-caller \
  --set auth.enabled=false \
  --set architecture=standalone \
  --wait

# Install PostgreSQL
helm install postgres bitnami/postgresql \
  --namespace ai-caller \
  --set auth.username=aicaller \
  --set auth.password=aicaller \
  --set auth.database=aicaller \
  --wait

# Install Qdrant
kubectl apply -n ai-caller -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: qdrant
spec:
  replicas: 1
  selector:
    matchLabels: {app: qdrant}
  template:
    metadata:
      labels: {app: qdrant}
    spec:
      containers:
        - name: qdrant
          image: qdrant/qdrant:v1.9.3
          ports:
            - containerPort: 6333
---
apiVersion: v1
kind: Service
metadata:
  name: qdrant
spec:
  selector: {app: qdrant}
  ports:
    - port: 6333
EOF

# Install Vault (dev mode for Minikube — NOT production)
helm install vault hashicorp/vault \
  --namespace ai-caller \
  --set server.dev.enabled=true \
  --set server.dev.devRootToken=minikube-root-token \
  --wait
```

### Step 3 — Build service images into Minikube

```bash
# Point Docker to Minikube's registry (no external push needed)
eval $(minikube docker-env)

# Build all CPU service images
for svc in scheduler dispatcher conversation_state traffic_controller \
           admission_controller stt intent_detection rag llm_orchestrator \
           tts audio_bridge; do
  echo "Building $svc..."
  docker build \
    -f services/${svc}/Dockerfile \
    -t ai-caller/${svc}:1.0.0 \
    .
done

echo "All images built."
```

### Step 4 — Create Kubernetes secrets

```bash
# Vault AppRole credentials (dev mode uses token auth — substitute role/secret for prod)
kubectl create secret generic vault-approle \
  --namespace ai-caller \
  --from-literal=role-id=minikube-role \
  --from-literal=secret-id=minikube-secret

# FreeSWITCH secrets (dummy values for Minikube — no real SIP gateway)
kubectl create secret generic freeswitch-secrets \
  --namespace ai-caller \
  --from-literal=ESL_PASSWORD=ClueCon \
  --from-literal=SIP_GW1_USER=test \
  --from-literal=SIP_GW1_PASS=test \
  --from-literal=SIP_GW1_PROXY=sip.example.com \
  --from-literal=SIP_GW2_USER=test \
  --from-literal=SIP_GW2_PASS=test \
  --from-literal=SIP_GW2_PROXY=sip2.example.com
```

### Step 5 — Seed Vault inside the pod

```bash
# Get the Vault pod name
VAULT_POD=$(kubectl get pod -n ai-caller -l app.kubernetes.io/name=vault -o jsonpath='{.items[0].metadata.name}')

kubectl exec -n ai-caller $VAULT_POD -- vault secrets enable -path=secret kv-v2

kubectl exec -n ai-caller $VAULT_POD -- vault kv put secret/database/scheduler \
  dsn="postgresql+asyncpg://aicaller:aicaller@postgres-postgresql:5432/aicaller"

kubectl exec -n ai-caller $VAULT_POD -- vault kv put secret/llm/gemini \
  api_key="YOUR_GEMINI_API_KEY"

kubectl exec -n ai-caller $VAULT_POD -- vault kv put secret/calls/caller_ids/default \
  number="+18005551000"
```

### Step 6 — Deploy the Helm chart

```bash
helm install ai-caller infra/helm/ai-caller/ \
  --namespace ai-caller \
  --set global.imageRegistry=""  \
  --set global.imagePullPolicy=Never \
  --set global.imageTag=1.0.0 \
  --set global.kafkaBootstrapServers="redpanda-kafka:9092" \
  --set global.redisUrl="redis://redis-master:6379" \
  --set global.qdrantUrl="http://qdrant:6333" \
  --set global.vaultAddr="http://vault:8200" \
  --set vllm.replicaCount=0 \
  --set whisper.replicaCount=0 \
  --set coquiTts.replicaCount=0 \
  --set freeswitch.replicaCount=0 \
  --wait --timeout=10m
```

> GPU services (`vllm`, `whisper`, `coquiTts`) are set to 0 replicas. The STT and TTS services will run with Google APIs only. If Google credentials are not present, the traffic controller will detect errors and you will see fallback mode activate (which points to the disabled Whisper/Coqui pods — those calls will be DLQ'd in a real Minikube environment).

### Step 7 — Run database migrations in-cluster

```bash
# Port-forward Postgres
kubectl port-forward -n ai-caller svc/postgres-postgresql 5432:5432 &

# Run migration
SQLALCHEMY_URL=postgresql+asyncpg://aicaller:aicaller@localhost:5432/aicaller \
  alembic -c services/scheduler/alembic.ini upgrade head

kill %1  # stop port-forward
```

### Step 8 — Verify deployment

```bash
# All pods should reach Running state
kubectl get pods -n ai-caller -w

# Check a service health endpoint
kubectl port-forward -n ai-caller svc/ai-caller-scheduler 8001:8001 &
curl http://localhost:8001/healthz
# Expected: {"status": "ok"}

# Check KEDA ScaledObjects registered
kubectl get scaledobject -n ai-caller

# Tail a service log
kubectl logs -n ai-caller -l app.kubernetes.io/component=stt -f
```

### Minikube teardown

```bash
helm uninstall ai-caller -n ai-caller
minikube stop
minikube delete
```

---

## On-Premises Bare-Metal Deployment (Rancher / RKE2)

This section covers a production bare-metal deployment using Rancher as the cluster manager and RKE2 as the Kubernetes distribution. GPU nodes are tainted with `nvidia.com/gpu=true:NoSchedule` so only GPU workloads are scheduled on them.

### Infrastructure requirements

| Node role | Min count | CPU | RAM | Storage | GPU |
|-----------|-----------|-----|-----|---------|-----|
| Control plane + etcd | 3 | 8 cores | 16 GB | 200 GB NVMe | — |
| CPU workers | 10 | 32 cores | 64 GB | 500 GB NVMe | — |
| GPU workers (STT/TTS) | 2 | 16 cores | 64 GB | 500 GB NVMe | 1× NVIDIA L4 or A10 |
| GPU workers (LLM) | 2 | 16 cores | 80 GB | 500 GB NVMe | 1× NVIDIA A100 80GB |

**Network requirements:**
- All nodes reachable on a flat L2 network (for FreeSWITCH RTP with `hostNetwork: true`)
- UDP ports 16384–32768 open between FreeSWITCH nodes and the PSTN SIP gateway
- TCP 5080 (SIP) open to the SIP gateway
- TCP 8021 (ESL) restricted to the `ai-caller` Kubernetes namespace CIDR only

### Step 1 — Prepare all nodes

Run on **every node** (control plane and workers):

```bash
# Disable swap (required by Kubernetes)
swapoff -a
sed -i '/swap/d' /etc/fstab

# Load required kernel modules
cat <<EOF > /etc/modules-load.d/rke2.conf
overlay
br_netfilter
EOF
modprobe overlay br_netfilter

# Sysctl settings for Kubernetes networking
cat <<EOF > /etc/sysctl.d/99-rke2.conf
net.bridge.bridge-nf-call-iptables  = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward                 = 1
EOF
sysctl --system

# Install container runtime (containerd via RKE2)
# RKE2 bundles its own containerd — no separate install needed
```

Run additionally on **GPU nodes only**:

```bash
# Install NVIDIA drivers (example for Ubuntu 22.04)
apt-get install -y nvidia-driver-535 nvidia-utils-535

# Install nvidia-container-toolkit
curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey | \
  gpg --dearmor -o /usr/share/keyrings/nvidia-container-toolkit-keyring.gpg

curl -s -L https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list | \
  sed 's#deb https://#deb [signed-by=/usr/share/keyrings/nvidia-container-toolkit-keyring.gpg] https://#g' | \
  tee /etc/apt/sources.list.d/nvidia-container-toolkit.list

apt-get update
apt-get install -y nvidia-container-toolkit

# Configure containerd to use nvidia runtime
nvidia-ctk runtime configure --runtime=containerd
systemctl restart containerd

# Verify GPU is visible
nvidia-smi
```

### Step 2 — Install RKE2 on control plane nodes

Run on the **first control plane node**:

```bash
curl -sfL https://get.rke2.io | sh -

mkdir -p /etc/rancher/rke2
cat <<EOF > /etc/rancher/rke2/config.yaml
# First server node — initialises the cluster
cluster-init: true
tls-san:
  - <LOAD_BALANCER_IP_OR_FQDN>
  - <NODE_IP>
node-label:
  - "node-role=control-plane"
EOF

systemctl enable rke2-server
systemctl start rke2-server

# Export kubeconfig
export KUBECONFIG=/etc/rancher/rke2/rke2.yaml
ln -s /var/lib/rancher/rke2/bin/kubectl /usr/local/bin/kubectl

# Get the join token for additional nodes
cat /var/lib/rancher/rke2/server/node-token
```

Run on the **second and third control plane nodes**:

```bash
curl -sfL https://get.rke2.io | sh -

mkdir -p /etc/rancher/rke2
cat <<EOF > /etc/rancher/rke2/config.yaml
server: https://<FIRST_CONTROL_PLANE_IP>:9345
token: <NODE_TOKEN_FROM_ABOVE>
tls-san:
  - <LOAD_BALANCER_IP_OR_FQDN>
node-label:
  - "node-role=control-plane"
EOF

systemctl enable rke2-server
systemctl start rke2-server
```

### Step 3 — Join CPU worker nodes

Run on **each CPU worker**:

```bash
curl -sfL https://get.rke2.io | INSTALL_RKE2_TYPE="agent" sh -

mkdir -p /etc/rancher/rke2
cat <<EOF > /etc/rancher/rke2/config.yaml
server: https://<LOAD_BALANCER_IP>:9345
token: <NODE_TOKEN>
node-label:
  - "workload-type=cpu"
EOF

systemctl enable rke2-agent
systemctl start rke2-agent
```

### Step 4 — Join GPU worker nodes

Run on **each GPU worker** (L4/A10 nodes for STT/TTS):

```bash
curl -sfL https://get.rke2.io | INSTALL_RKE2_TYPE="agent" sh -

mkdir -p /etc/rancher/rke2
cat <<EOF > /etc/rancher/rke2/config.yaml
server: https://<LOAD_BALANCER_IP>:9345
token: <NODE_TOKEN>
node-label:
  - "cloud.google.com/gke-accelerator=nvidia-l4"
  - "workload-type=gpu"
node-taint:
  - "nvidia.com/gpu=true:NoSchedule"
EOF

# containerd config for nvidia (add to existing config)
cat <<EOF >> /var/lib/rancher/rke2/agent/etc/containerd/config.toml
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia]
  runtime_type = "io.containerd.runc.v2"
  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia.options]
    BinaryName = "/usr/bin/nvidia-container-runtime"
EOF

systemctl enable rke2-agent
systemctl start rke2-agent
```

Run on **A100 GPU workers** (LLM inference) — identical to above but with a different label:

```bash
# In the config.yaml node-label section, use:
node-label:
  - "cloud.google.com/gke-accelerator=nvidia-a100-80gb"
  - "workload-type=gpu-llm"
node-taint:
  - "nvidia.com/gpu=true:NoSchedule"
```

### Step 5 — Install NVIDIA device plugin

```bash
kubectl create namespace gpu-operator

helm repo add nvidia https://helm.ngc.nvidia.com/nvidia
helm repo update

helm install gpu-operator nvidia/gpu-operator \
  --namespace gpu-operator \
  --set driver.enabled=false \
  --set toolkit.enabled=false \
  --set devicePlugin.enabled=true \
  --wait

# Verify GPUs are visible to Kubernetes
kubectl get nodes -o json | jq '.items[].status.allocatable | select(."nvidia.com/gpu")'
```

### Step 6 — Set up external HashiCorp Vault (HA)

> Vault must be deployed **outside** the Kubernetes cluster on dedicated nodes for production. This example uses three Vault nodes with Integrated Storage (Raft).

```bash
# On each of 3 dedicated Vault nodes:
apt-get install -y vault

cat <<EOF > /etc/vault.d/vault.hcl
storage "raft" {
  path    = "/opt/vault/data"
  node_id = "vault-node-$(hostname)"

  retry_join {
    leader_api_addr = "https://vault-node-1:8200"
  }
  retry_join {
    leader_api_addr = "https://vault-node-2:8200"
  }
  retry_join {
    leader_api_addr = "https://vault-node-3:8200"
  }
}

listener "tcp" {
  address       = "0.0.0.0:8200"
  tls_cert_file = "/opt/vault/tls/vault.crt"
  tls_key_file  = "/opt/vault/tls/vault.key"
}

api_addr     = "https://$(hostname -f):8200"
cluster_addr = "https://$(hostname -f):8201"
ui           = true
EOF

systemctl enable vault
systemctl start vault

# On vault-node-1 only — initialise the cluster
vault operator init \
  -key-shares=5 \
  -key-threshold=3 \
  -format=json > /root/vault-init.json   # SECURE THIS FILE

# Unseal all three nodes
vault operator unseal <KEY_1>
vault operator unseal <KEY_2>
vault operator unseal <KEY_3>
```

Configure Vault secrets for production:

```bash
export VAULT_ADDR=https://vault-node-1:8200
export VAULT_TOKEN=<ROOT_TOKEN>  # Rotate immediately after setup

vault secrets enable -path=secret kv-v2
vault auth enable approle

# Create policy
vault policy write ai-caller - <<EOF
path "secret/data/database/*"    { capabilities = ["read"] }
path "secret/data/llm/*"         { capabilities = ["read"] }
path "secret/data/calls/*"       { capabilities = ["read"] }
EOF

# Create AppRole
vault write auth/approle/role/ai-caller \
  token_policies="ai-caller" \
  token_ttl=1h \
  token_max_ttl=4h \
  secret_id_ttl=720h

# Get role-id and secret-id for K8s secrets
vault read auth/approle/role/ai-caller/role-id
vault write -f auth/approle/role/ai-caller/secret-id

# Populate production secrets
vault kv put secret/database/scheduler \
  dsn="postgresql+asyncpg://<USER>:<PASS>@<PG_HOST>:5432/aicaller"

vault kv put secret/llm/gemini api_key="<GEMINI_KEY>"

vault kv put secret/calls/caller_ids/default number="+1<YOUR_CALLER_ID>"
```

### Step 7 — Deploy Kafka, Redis, PostgreSQL, Qdrant on-prem

```bash
# Kafka (3-broker KRaft cluster)
helm install kafka bitnami/kafka \
  --namespace ai-caller \
  --set replicaCount=3 \
  --set kraft.enabled=true \
  --set zookeeper.enabled=false \
  --set persistence.size=200Gi \
  --set resources.requests.cpu=2 \
  --set resources.requests.memory=4Gi \
  --wait

# Redis Cluster (3 primary + 3 replica)
helm install redis bitnami/redis \
  --namespace ai-caller \
  --set architecture=replication \
  --set auth.enabled=false \
  --set replica.replicaCount=3 \
  --set master.persistence.size=20Gi \
  --wait

# PostgreSQL (HA with replication)
helm install postgres bitnami/postgresql-ha \
  --namespace ai-caller \
  --set postgresql.username=aicaller \
  --set postgresql.password=<SECURE_PASSWORD> \
  --set postgresql.database=aicaller \
  --set postgresql.repmgrPassword=<REPMGR_PASSWORD> \
  --set persistence.size=100Gi \
  --wait

# Qdrant (3-node cluster)
helm repo add qdrant https://qdrant.github.io/qdrant-helm
helm install qdrant qdrant/qdrant \
  --namespace ai-caller \
  --set replicaCount=3 \
  --set persistence.size=200Gi \
  --wait
```

### Step 8 — Create production Kubernetes secrets

```bash
# Vault AppRole
kubectl create secret generic vault-approle \
  --namespace ai-caller \
  --from-literal=role-id=<VAULT_ROLE_ID> \
  --from-literal=secret-id=<VAULT_SECRET_ID>

# FreeSWITCH SIP + ESL credentials
kubectl create secret generic freeswitch-secrets \
  --namespace ai-caller \
  --from-literal=ESL_PASSWORD=<STRONG_ESL_PASSWORD> \
  --from-literal=SIP_GW1_USER=<GW1_USERNAME> \
  --from-literal=SIP_GW1_PASS=<GW1_PASSWORD> \
  --from-literal=SIP_GW1_PROXY=<GW1_SIP_PROXY_FQDN> \
  --from-literal=SIP_GW2_USER=<GW2_USERNAME> \
  --from-literal=SIP_GW2_PASS=<GW2_PASSWORD> \
  --from-literal=SIP_GW2_PROXY=<GW2_SIP_PROXY_FQDN>
```

### Step 9 — Push production Docker images

```bash
# Set your private registry
REGISTRY=registry.your-company.com
TAG=1.0.0

for svc in scheduler dispatcher conversation_state traffic_controller \
           admission_controller stt intent_detection rag llm_orchestrator \
           tts audio_bridge; do
  docker build -f services/${svc}/Dockerfile \
    -t ${REGISTRY}/ai-caller/${svc}:${TAG} .
  docker push ${REGISTRY}/ai-caller/${svc}:${TAG}
done

# GPU service images
docker build -f services/whisper_server/Dockerfile \
  --build-arg WHISPER_MODEL_SIZE=medium \
  -t ${REGISTRY}/ai-caller/whisper-stt:${TAG} .
docker push ${REGISTRY}/ai-caller/whisper-stt:${TAG}

docker build -f services/coqui_server/Dockerfile \
  -t ${REGISTRY}/ai-caller/coqui-tts:${TAG} .
docker push ${REGISTRY}/ai-caller/coqui-tts:${TAG}

docker build -f freeswitch/Dockerfile \
  -t ${REGISTRY}/ai-caller/freeswitch:${TAG} .
docker push ${REGISTRY}/ai-caller/freeswitch:${TAG}
```

### Step 10 — Deploy to production via Helm

```bash
# Create a production values override file
cat <<EOF > prod-override.yaml
global:
  imageRegistry: "registry.your-company.com"
  imageTag: "1.0.0"
  imagePullPolicy: Always
  kafkaBootstrapServers: "kafka:9092"
  redisUrl: "redis://redis-master:6379"
  qdrantUrl: "http://qdrant:6333"
  vaultAddr: "https://vault.your-company.com:8200"

scheduler:
  replicaCount: 2
dispatcher:
  replicaCount: 4
stt:
  replicaCount: 8
intentDetection:
  replicaCount: 4
rag:
  replicaCount: 3
llmOrchestrator:
  replicaCount: 4
tts:
  replicaCount: 6
audioBridge:
  replicaCount: 10
freeswitch:
  replicaCount: 4
whisper:
  replicaCount: 2
vllm:
  replicaCount: 2
coquiTts:
  replicaCount: 2
EOF

helm install ai-caller infra/helm/ai-caller/ \
  --namespace ai-caller \
  --values prod-override.yaml \
  --atomic \
  --wait \
  --timeout 15m
```

### Step 11 — Run migrations in-cluster

```bash
# Create a one-shot migration job
kubectl run db-migrate \
  --namespace ai-caller \
  --image=registry.your-company.com/ai-caller/scheduler:1.0.0 \
  --restart=Never \
  --env="SQLALCHEMY_URL=postgresql+asyncpg://aicaller:<PASS>@postgres-postgresql-ha:5432/aicaller" \
  --command -- \
  python -m alembic -c services/scheduler/alembic.ini upgrade head

# Wait for completion
kubectl wait --for=condition=complete --timeout=120s job/db-migrate -n ai-caller 2>/dev/null || \
kubectl logs -n ai-caller db-migrate
kubectl delete pod db-migrate -n ai-caller
```

### Step 12 — Verify production deployment

```bash
# All pods Running
kubectl get pods -n ai-caller

# KEDA ScaledObjects active
kubectl get scaledobject -n ai-caller

# GPU pods have GPU allocated
kubectl describe pod -n ai-caller -l app.kubernetes.io/component=whisper-stt | grep nvidia

# Test admission controller
kubectl port-forward -n ai-caller svc/ai-caller-admission-controller 8005:8005 &
curl -s -X POST http://localhost:8005/v1/admission/acquire \
  -H 'Content-Type: application/json' \
  -d '{"session_id":"test","cluster_name":"fs-cluster-prod-1"}' | jq .
# Expected: {"allowed": true}

# Verify active call count (should be 1 after above)
curl -s http://localhost:8005/v1/admission/status | jq .
```

### Upgrading

```bash
# Build new images and push with new tag
TAG=1.1.0
# ... (build and push as in Step 9)

# Rolling upgrade — Helm handles rollout ordering
helm upgrade ai-caller infra/helm/ai-caller/ \
  --namespace ai-caller \
  --values prod-override.yaml \
  --set global.imageTag=1.1.0 \
  --atomic \
  --wait \
  --timeout 15m
```

---

## Database Migrations

Migrations use **Alembic** with an async `asyncpg` runner. The migration scripts are in `services/scheduler/migrations/versions/`.

```bash
# Apply all pending migrations
SQLALCHEMY_URL=postgresql+asyncpg://user:pass@host:5432/aicaller \
  alembic -c services/scheduler/alembic.ini upgrade head

# Roll back one migration
SQLALCHEMY_URL=... alembic -c services/scheduler/alembic.ini downgrade -1

# Show current migration state
SQLALCHEMY_URL=... alembic -c services/scheduler/alembic.ini current

# Generate a new migration after model changes
SQLALCHEMY_URL=... alembic -c services/scheduler/alembic.ini \
  revision --autogenerate -m "add_campaign_settings_table"
```

| Migration | Description |
|-----------|-------------|
| `001` | Creates `scheduled_calls` table with all columns and basic indexes |
| `002` | Adds partial index `ix_scheduled_calls_pending_due` on `(priority DESC, scheduled_at ASC) WHERE status='pending'` — keeps the scheduler poll sub-millisecond at scale |

---

## Configuration Reference

All services read configuration from environment variables. Sensitive values (database DSNs, API keys) are resolved from Vault at startup.

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | Yes | — | Kafka broker list |
| `REDIS_URL` | Yes | — | Redis URL (`redis://host:6379`) |
| `QDRANT_URL` | Yes | — | Qdrant URL (`http://host:6333`) |
| `VAULT_ADDR` | Yes | — | Vault server URL |
| `VAULT_ROLE_ID` | Yes | — | AppRole role ID (from K8s secret) |
| `VAULT_SECRET_ID` | Yes | — | AppRole secret ID (from K8s secret) |
| `CONVERSATION_STATE_URL` | Yes | `http://conversation-state:8003` | Internal service URL |
| `RAG_SERVICE_URL` | Yes | `http://rag-service:8008` | Internal service URL |
| `WHISPER_BASE_URL` | No | `http://whisper-service:8000` | Whisper server URL |
| `VLLM_BASE_URL` | No | `http://vllm-service:8000` | vLLM server URL |
| `COQUI_TTS_URL` | No | `http://coqui-tts:5002` | Coqui TTS server URL |
| `GEMINI_MODEL` | No | `gemini-1.5-flash` | Gemini model name |
| `MAX_CONCURRENT_CALLS` | No | `10000` | Global admission cap |
| `MAX_CALLS_PER_CLUSTER` | No | `2500` | Per-cluster admission cap |
| `SESSION_TTL_S` | No | `3600` | Redis session TTL in seconds |
| `STT_WORKER_COUNT` | No | `4` | Async STT worker count per pod |
| `TTS_WORKER_COUNT` | No | `4` | Async TTS worker count per pod |

---

## Observability

### Structured Logs

All services emit JSON logs to stdout via `structlog`. Every log line includes `service_name`, `trace_id`, `call_session_id`, and a UTC `timestamp`. Ship to your log aggregator (Loki, Elasticsearch, Splunk) with a DaemonSet log forwarder.

```bash
# Tail logs for all STT pods
kubectl logs -n ai-caller -l app.kubernetes.io/component=stt -f --max-log-requests=8

# Filter for a specific call session
kubectl logs -n ai-caller -l app.kubernetes.io/component=stt -f | \
  jq 'select(.call_session_id == "YOUR-SESSION-UUID")'
```

### Key Redis Metrics

```bash
# Current active calls (global)
redis-cli GET admission:global:active_calls

# STT fallback status
redis-cli GET global:stt_fallback_active      # 0=normal, 1=fallback
redis-cli GET global:degraded_mode_active     # 0=normal, 1=degraded

# STT latency percentiles (last 100 samples, ms)
redis-cli LRANGE metrics:stt:latency_ms 0 -1

# STT error count (rolling 60s window)
redis-cli GET metrics:stt:error_count_1m
```

### Kafka Consumer Lag

Consumer lag drives KEDA autoscaling. Monitor it via:

```bash
# If using Redpanda
rpk group describe stt-group
rpk group describe llm-orchestrator-group

# If using Kafka
kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group stt-group
```

---

## Troubleshooting

### Scheduler not picking up calls

```bash
# Check that the partial index exists
psql $DATABASE_URL -c "\d scheduled_calls"

# Confirm rows are in 'pending' state
psql $DATABASE_URL -c "SELECT status, COUNT(*) FROM scheduled_calls GROUP BY status;"

# Check for lock contention
psql $DATABASE_URL -c "SELECT * FROM pg_locks WHERE NOT granted;"
```

### Calls failing at dispatch

```bash
# Check ESL connectivity from Dispatcher pod
kubectl exec -n ai-caller deploy/ai-caller-dispatcher -- \
  python -c "import socket; s=socket.create_connection(('freeswitch', 8021), timeout=5); print('ESL reachable')"

# Check admission controller
kubectl logs -n ai-caller -l app.kubernetes.io/component=admission-controller | tail -50
```

### STT fallback stuck on

```bash
# Manually reset the fallback flag
redis-cli SET global:stt_fallback_active 0
redis-cli SET global:degraded_mode_active 0

# Delete the latency sample list to give the monitor a clean slate
redis-cli DEL metrics:stt:latency_ms
redis-cli DEL metrics:stt:error_count_1m
```

### GPU pod stuck in Pending

```bash
# Check if GPU nodes have the correct labels
kubectl get nodes --show-labels | grep nvidia

# Check if the taint is present
kubectl describe node <GPU_NODE> | grep Taints

# Check if the GPU resource is allocatable
kubectl describe node <GPU_NODE> | grep -A5 Allocatable
# Should show: nvidia.com/gpu: 1

# Check device plugin logs
kubectl logs -n gpu-operator -l app=nvidia-device-plugin-daemonset
```

### Vault secrets not resolving

```bash
# Test Vault reachability from inside a service pod
kubectl exec -n ai-caller deploy/ai-caller-scheduler -- \
  curl -sf $VAULT_ADDR/v1/sys/health | jq .

# Test AppRole login manually
kubectl exec -n ai-caller deploy/ai-caller-scheduler -- \
  python -c "
import hvac, os
c = hvac.Client(url=os.environ['VAULT_ADDR'])
c.auth.approle.login(os.environ['VAULT_ROLE_ID'], os.environ['VAULT_SECRET_ID'])
print('authenticated:', c.is_authenticated())
"
```

### Kafka consumer lag building up

```bash
# Scale up the relevant service manually (KEDA will also do this automatically)
kubectl scale deploy ai-caller-stt --replicas=16 -n ai-caller

# Check if Kafka partitions are balanced
rpk topic describe call.audio.stream.in

# Check for deserialization errors in DLQ
rpk topic consume call.audio.stream.in.dlq --num 5
```

### High memory usage on intent-detection pods

The NLI model (`cross-encoder/nli-MiniLM2-L6-H768`) loads into process memory. If pods are OOMKilled:

```bash
# Increase the memory limit in values.yaml
intentDetection:
  resources:
    limits:
      memory: "6Gi"

helm upgrade ai-caller infra/helm/ai-caller/ --namespace ai-caller --reuse-values \
  --set intentDetection.resources.limits.memory=6Gi
```

---

## Running Tests

```bash
# Unit tests only (no external deps — runs in CI with no infra)
pytest tests/unit/ -v

# Integration tests (uses fakeredis + mocks — still no external deps)
pytest tests/integration/ -v

# Full suite with coverage
pytest tests/ --cov=shared --cov=services \
  --cov-report=term-missing \
  --cov-report=html:htmlcov \
  -v

# Run a single test file
pytest tests/unit/test_pii_masker.py -v

# Type check the shared library
mypy shared/ --ignore-missing-imports
```
