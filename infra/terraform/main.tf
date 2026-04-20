terraform {
  required_version = ">= 1.7"
  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.30"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.13"
    }
    rancher2 = {
      source  = "rancher/rancher2"
      version = "~> 4.1"
    }
  }

  backend "s3" {
    bucket         = "ai-caller-terraform-state"
    key            = "prod/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "terraform-locks"
    encrypt        = true
  }
}

# ── Rancher2 provider (bare-metal K8s via Rancher) ───────────────────────────
provider "rancher2" {
  api_url   = var.rancher_api_url
  token_key = var.rancher_token
}

# ── Kubernetes provider — uses the kubeconfig from the provisioned cluster ───
provider "kubernetes" {
  config_path = module.k8s_cluster.kubeconfig_path
}

provider "helm" {
  kubernetes {
    config_path = module.k8s_cluster.kubeconfig_path
  }
}

# ── K8s Cluster ───────────────────────────────────────────────────────────────
module "k8s_cluster" {
  source = "./modules/k8s-cluster"

  cluster_name    = var.cluster_name
  rancher_api_url = var.rancher_api_url
  rancher_token   = var.rancher_token
  node_template   = var.node_template
  cpu_node_count  = var.cpu_node_count
}

# ── GPU Node Pool ─────────────────────────────────────────────────────────────
module "gpu_nodepool" {
  source = "./modules/gpu-nodepool"

  cluster_id         = module.k8s_cluster.cluster_id
  gpu_node_count     = var.gpu_node_count
  gpu_node_template  = var.gpu_node_template
}

# ── Namespaces ────────────────────────────────────────────────────────────────
resource "kubernetes_namespace" "ai_caller" {
  metadata {
    name = "ai-caller"
    labels = {
      "app.kubernetes.io/managed-by" = "terraform"
    }
  }
}

# ── Vault AppRole secret ──────────────────────────────────────────────────────
resource "kubernetes_secret" "vault_approle" {
  metadata {
    name      = "vault-approle"
    namespace = kubernetes_namespace.ai_caller.metadata[0].name
  }
  data = {
    "role-id"   = var.vault_role_id
    "secret-id" = var.vault_secret_id
  }
  type = "Opaque"
}

# ── Helm: ai-caller chart ─────────────────────────────────────────────────────
resource "helm_release" "ai_caller" {
  name       = "ai-caller"
  namespace  = kubernetes_namespace.ai_caller.metadata[0].name
  chart      = "${path.module}/../../helm/ai-caller"
  version    = "1.0.0"
  atomic     = true
  wait       = true
  timeout    = 600

  values = [
    file("${path.module}/../../helm/ai-caller/values.yaml"),
    var.helm_values_override,
  ]

  set {
    name  = "global.kafkaBootstrapServers"
    value = var.kafka_bootstrap_servers
  }
  set {
    name  = "global.redisUrl"
    value = var.redis_url
  }
  set {
    name  = "global.qdrantUrl"
    value = var.qdrant_url
  }
  set {
    name  = "global.vaultAddr"
    value = var.vault_addr
  }
  set {
    name  = "global.imageRegistry"
    value = var.image_registry
  }
  set {
    name  = "global.imageTag"
    value = var.image_tag
  }

  depends_on = [
    module.k8s_cluster,
    module.gpu_nodepool,
    kubernetes_secret.vault_approle,
  ]
}

# ── Helm: KEDA ────────────────────────────────────────────────────────────────
resource "helm_release" "keda" {
  name             = "keda"
  namespace        = "keda"
  repository       = "https://kedacore.github.io/charts"
  chart            = "keda"
  version          = "2.14.0"
  create_namespace = true
  atomic           = true
  wait             = true
  timeout          = 300
}

resource "kubernetes_manifest" "keda_scaledobjects" {
  for_each = fileset("${path.module}/../../keda", "*.yaml")
  manifest = yamldecode(file("${path.module}/../../keda/${each.value}"))
  depends_on = [helm_release.keda, helm_release.ai_caller]
}
