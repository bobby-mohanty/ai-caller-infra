variable "cluster_name" {
  type        = string
  description = "Rancher K8s cluster name"
  default     = "ai-caller-prod"
}

variable "rancher_api_url" {
  type        = string
  description = "Rancher server URL"
}

variable "rancher_token" {
  type        = string
  sensitive   = true
  description = "Rancher API token"
}

variable "node_template" {
  type        = string
  description = "Rancher node template name for CPU workers"
}

variable "cpu_node_count" {
  type    = number
  default = 10
}

variable "gpu_node_template" {
  type        = string
  description = "Rancher node template name for GPU workers"
}

variable "gpu_node_count" {
  type    = number
  default = 4
}

variable "kafka_bootstrap_servers" {
  type    = string
  default = "kafka-broker:9092"
}

variable "redis_url" {
  type    = string
  default = "redis://redis-cluster:6379"
}

variable "qdrant_url" {
  type    = string
  default = "http://qdrant:6333"
}

variable "vault_addr" {
  type    = string
  default = "https://vault.internal:8200"
}

variable "vault_role_id" {
  type      = string
  sensitive = true
}

variable "vault_secret_id" {
  type      = string
  sensitive = true
}

variable "image_registry" {
  type    = string
  default = "your-registry.example.com"
}

variable "image_tag" {
  type    = string
  default = "1.0.0"
}

variable "helm_values_override" {
  type    = string
  default = ""
}
