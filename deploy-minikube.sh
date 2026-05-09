#!/usr/bin/env bash
# deploy-minikube.sh — Full local deployment of AI-Caller-Infra on Minikube.
# No external APIs: Whisper (CPU), Coqui TTS (CPU), and Ollama/tinyllama handle
# all inference locally. Google STT/TTS and Gemini are not used.
#
# Usage:
#   ./deploy-minikube.sh           — deploy everything
#   ./deploy-minikube.sh --teardown — destroy cluster and all resources

set -euo pipefail

# ── Colours ─────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()    { echo -e "${CYAN}[INFO]${NC}  $*"; }
success() { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
die()     { echo -e "${RED}[ERROR]${NC} $*" >&2; exit 1; }

NAMESPACE="ai-caller"
RELEASE="ai-caller"
CHART="infra/helm/ai-caller"
VALUES_MINIKUBE="infra/helm/ai-caller/values.minikube.yaml"

# ── Teardown mode ─────────────────────────────────────────────────────────
if [[ "${1:-}" == "--teardown" ]]; then
  warn "Tearing down Minikube cluster..."
  helm uninstall "$RELEASE" -n "$NAMESPACE" 2>/dev/null || true
  minikube stop
  minikube delete
  success "Minikube cluster deleted."
  exit 0
fi

# ── Prerequisites check ───────────────────────────────────────────────────
info "Checking prerequisites..."
for cmd in minikube kubectl helm docker; do
  command -v "$cmd" &>/dev/null || die "'$cmd' not found. Please install it first."
done
success "All prerequisites found."

# ── Step 1: Start Minikube ────────────────────────────────────────────────
info "Step 1/9 — Starting Minikube..."
if minikube status --format='{{.Host}}' 2>/dev/null | grep -q "Running"; then
  success "Minikube already running, skipping start."
else
  minikube start \
    --cpus=8 \
    --memory=16384 \
    --disk-size=60g \
    --driver=docker \
    --kubernetes-version=v1.29.4
fi

info "Enabling Minikube addons..."
minikube addons enable ingress       2>/dev/null || warn "ingress addon may already be enabled"
minikube addons enable metrics-server 2>/dev/null || warn "metrics-server addon may already be enabled"

kubectl get nodes
success "Minikube ready."

# ── Step 2: Install infrastructure dependencies ───────────────────────────
info "Step 2/9 — Installing infrastructure dependencies..."

helm repo add kedacore  https://kedacore.github.io/charts   2>/dev/null || true
helm repo add bitnami   https://charts.bitnami.com/bitnami  2>/dev/null || true
helm repo add hashicorp https://helm.releases.hashicorp.com 2>/dev/null || true
helm repo update

kubectl create namespace "$NAMESPACE" 2>/dev/null || warn "Namespace $NAMESPACE already exists."

# KEDA
if helm status keda -n keda &>/dev/null; then
  warn "KEDA already installed, skipping."
else
  info "Installing KEDA..."
  helm install keda kedacore/keda \
    --namespace keda \
    --create-namespace \
    --version 2.14.0 \
    --wait
fi

# Kafka (bitnami/kafka with KRaft — no Zookeeper)
if helm status redpanda -n "$NAMESPACE" &>/dev/null; then
  warn "Kafka (redpanda) already installed, skipping."
else
  info "Installing Kafka..."
  helm install redpanda bitnami/kafka \
    --namespace "$NAMESPACE" \
    --set replicaCount=1 \
    --set zookeeper.enabled=false \
    --set kraft.enabled=true \
    --wait
fi

# Redis
if helm status redis -n "$NAMESPACE" &>/dev/null; then
  warn "Redis already installed, skipping."
else
  info "Installing Redis..."
  helm install redis bitnami/redis \
    --namespace "$NAMESPACE" \
    --set auth.enabled=false \
    --set architecture=standalone \
    --wait
fi

# PostgreSQL
if helm status postgres -n "$NAMESPACE" &>/dev/null; then
  warn "PostgreSQL already installed, skipping."
else
  info "Installing PostgreSQL..."
  helm install postgres bitnami/postgresql \
    --namespace "$NAMESPACE" \
    --set auth.username=aicaller \
    --set auth.password=aicaller \
    --set auth.database=aicaller \
    --wait
fi

# Qdrant
if kubectl get deployment qdrant -n "$NAMESPACE" &>/dev/null; then
  warn "Qdrant already deployed, skipping."
else
  info "Deploying Qdrant..."
  kubectl apply -n "$NAMESPACE" -f - <<'EOF'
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
fi

# Vault (dev mode — NOT production)
if helm status vault -n "$NAMESPACE" &>/dev/null; then
  warn "Vault already installed, skipping."
else
  info "Installing Vault (dev mode)..."
  helm install vault hashicorp/vault \
    --namespace "$NAMESPACE" \
    --set server.dev.enabled=true \
    --set server.dev.devRootToken=minikube-root-token \
    --wait
fi

# Ollama — local LLM inference server (OpenAI-compatible API, replaces vLLM)
if kubectl get deployment ollama -n "$NAMESPACE" &>/dev/null; then
  warn "Ollama already deployed, skipping."
else
  info "Deploying Ollama..."
  kubectl apply -n "$NAMESPACE" -f - <<'EOF'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ollama
spec:
  replicas: 1
  selector:
    matchLabels: {app: ollama}
  template:
    metadata:
      labels: {app: ollama}
    spec:
      containers:
        - name: ollama
          image: ollama/ollama:latest
          ports:
            - containerPort: 11434
          resources:
            requests:
              cpu: "1000m"
              memory: "2Gi"
            limits:
              cpu: "4000m"
              memory: "6Gi"
          volumeMounts:
            - name: ollama-data
              mountPath: /root/.ollama
      volumes:
        - name: ollama-data
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: ollama
spec:
  selector: {app: ollama}
  ports:
    - port: 11434
      targetPort: 11434
EOF
fi

success "Infrastructure dependencies ready."

# ── Step 3: Build service images into Minikube's Docker ──────────────────
info "Step 3/9 — Building service images inside Minikube Docker context..."

eval "$(minikube docker-env)"

info "Building base image..."
docker build -f Dockerfile.base -t ai-caller/base:1.0.0 .

# CPU services
CPU_SERVICES=(
  scheduler
  dispatcher
  conversation_state
  traffic_controller
  admission_controller
  stt
  intent_detection
  rag
  llm_orchestrator
  tts
  audio_bridge
)

for svc in "${CPU_SERVICES[@]}"; do
  image_name="${svc//_/-}"
  info "Building ai-caller/${image_name}:1.0.0 ..."
  docker build \
    -f "services/${svc}/Dockerfile" \
    -t "ai-caller/${image_name}:1.0.0" \
    .
done

# Whisper — CPU Dockerfile (tiny model, int8)
info "Building ai-caller/whisper-stt:1.0.0 (CPU, tiny model)..."
docker build \
  -f services/whisper_server/Dockerfile.cpu \
  --build-arg WHISPER_MODEL_SIZE=tiny \
  -t ai-caller/whisper-stt:1.0.0 \
  .

# Coqui TTS — CPU Dockerfile
info "Building ai-caller/coqui-tts:1.0.0 (CPU)..."
docker build \
  -f services/coqui_server/Dockerfile.cpu \
  -t ai-caller/coqui-tts:1.0.0 \
  .

success "All service images built."

# ── Step 4: Create Kubernetes secrets ────────────────────────────────────
info "Step 4/9 — Creating Kubernetes secrets..."

kubectl create secret generic vault-approle \
  --namespace "$NAMESPACE" \
  --from-literal=role-id=minikube-role \
  --from-literal=secret-id=minikube-secret \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl create secret generic freeswitch-secrets \
  --namespace "$NAMESPACE" \
  --from-literal=ESL_PASSWORD=ClueCon \
  --from-literal=SIP_GW1_USER=test \
  --from-literal=SIP_GW1_PASS=test \
  --from-literal=SIP_GW1_PROXY=sip.example.com \
  --from-literal=SIP_GW2_USER=test \
  --from-literal=SIP_GW2_PASS=test \
  --from-literal=SIP_GW2_PROXY=sip2.example.com \
  --dry-run=client -o yaml | kubectl apply -f -

success "Secrets created."

# ── Step 5: Seed Vault ────────────────────────────────────────────────────
info "Step 5/9 — Seeding Vault with local dev secrets..."

VAULT_POD=$(kubectl get pod -n "$NAMESPACE" -l app.kubernetes.io/name=vault \
  -o jsonpath='{.items[0].metadata.name}')

kubectl exec -n "$NAMESPACE" "$VAULT_POD" -- \
  vault secrets enable -path=secret kv-v2 2>/dev/null || warn "kv-v2 may already be enabled"

kubectl exec -n "$NAMESPACE" "$VAULT_POD" -- \
  vault kv put secret/database/scheduler \
    dsn="postgresql+asyncpg://aicaller:aicaller@postgres-postgresql:5432/aicaller"

# Gemini key intentionally blank — LLM orchestrator will fail Gemini immediately
# and auto-fall back to Ollama (VLLM_BASE_URL=http://ollama:11434).
kubectl exec -n "$NAMESPACE" "$VAULT_POD" -- \
  vault kv put secret/llm/gemini \
    api_key="not-used-local-mode"

kubectl exec -n "$NAMESPACE" "$VAULT_POD" -- \
  vault kv put secret/calls/caller_ids/default \
    number="+18005551000"

success "Vault seeded."

# ── Step 6: Deploy the Helm chart ────────────────────────────────────────
info "Step 6/9 — Deploying ai-caller Helm chart..."

if helm status "$RELEASE" -n "$NAMESPACE" &>/dev/null; then
  info "Upgrading existing release..."
  helm upgrade "$RELEASE" "$CHART" \
    --namespace "$NAMESPACE" \
    -f "$VALUES_MINIKUBE" \
    --wait --timeout=10m
else
  helm install "$RELEASE" "$CHART" \
    --namespace "$NAMESPACE" \
    -f "$VALUES_MINIKUBE" \
    --wait --timeout=10m
fi

success "Helm chart deployed."

# ── Step 7: Pull Ollama model ─────────────────────────────────────────────
info "Step 7/9 — Pulling tinyllama model into Ollama (this may take a few minutes)..."

OLLAMA_POD=$(kubectl get pod -n "$NAMESPACE" -l app=ollama \
  -o jsonpath='{.items[0].metadata.name}')

kubectl exec -n "$NAMESPACE" "$OLLAMA_POD" -- ollama pull tinyllama

success "tinyllama model ready."

# ── Step 8: Seed Redis fallback flags ────────────────────────────────────
info "Step 8/9 — Setting Redis fallback flags (force local inference mode)..."

# Port-forward Redis temporarily
kubectl port-forward -n "$NAMESPACE" svc/redis-master 6379:6379 &
RF_PID=$!
sleep 3

# global:stt_fallback_active=1 → STT uses Whisper, TTS uses Coqui (same flag)
# global:degraded_mode_active=1 → audio buffering uses larger chunks (reduces Whisper calls)
redis-cli -p 6379 SET global:stt_fallback_active 1
redis-cli -p 6379 SET global:degraded_mode_active 1

kill "$RF_PID" 2>/dev/null || true

success "Fallback flags set. All inference is now local (Whisper / Coqui / Ollama)."

# ── Step 9: Run database migrations ───────────────────────────────────────
info "Step 9/9 — Running Alembic database migrations..."

kubectl port-forward -n "$NAMESPACE" svc/postgres-postgresql 5432:5432 &
PF_PID=$!
sleep 3

SQLALCHEMY_URL="postgresql+asyncpg://aicaller:aicaller@localhost:5432/aicaller" \
  alembic -c services/scheduler/alembic.ini upgrade head || \
  warn "Alembic migration failed — run manually if alembic is not installed locally."

kill "$PF_PID" 2>/dev/null || true
success "Migrations done."

# ── Summary ────────────────────────────────────────────────────────────────
echo ""
info "Waiting for pods to become Ready (up to 5m)..."
kubectl wait pod --all \
  -n "$NAMESPACE" \
  --for=condition=Ready \
  --timeout=300s 2>/dev/null || warn "Some pods may still be starting."

echo ""
echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${GREEN}  AI-Caller-Infra deployed on Minikube — local-only mode${NC}"
echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo ""
echo -e "  ${CYAN}Inference stack (no external APIs):${NC}"
echo "    STT  → Whisper tiny   (CPU, int8)"
echo "    TTS  → Coqui VITS     (CPU)"
echo "    LLM  → Ollama tinyllama (CPU)"
echo ""
echo -e "  ${CYAN}Pod status:${NC}"
kubectl get pods -n "$NAMESPACE"
echo ""
echo -e "  ${CYAN}Useful commands:${NC}"
echo "  kubectl get pods -n $NAMESPACE -w"
echo "  kubectl port-forward -n $NAMESPACE svc/$RELEASE-scheduler 8001:8001"
echo "  curl http://localhost:8001/healthz"
echo "  kubectl logs -n $NAMESPACE -l app.kubernetes.io/component=stt -f"
echo "  kubectl logs -n $NAMESPACE -l app=ollama -f"
echo ""
echo -e "  ${YELLOW}Swap LLM model:${NC} kubectl exec -n $NAMESPACE \$(kubectl get pod -n $NAMESPACE -l app=ollama -o jsonpath='{.items[0].metadata.name}') -- ollama pull phi3:mini"
echo ""
echo -e "  Teardown: ${CYAN}./deploy-minikube.sh --teardown${NC}"
