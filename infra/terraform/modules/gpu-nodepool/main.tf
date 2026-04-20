terraform {
  required_providers {
    rancher2 = {
      source  = "rancher/rancher2"
      version = "~> 4.1"
    }
  }
}

resource "rancher2_node_pool" "gpu_workers" {
  cluster_id       = var.cluster_id
  name             = "gpu-workers"
  hostname_prefix  = "gpu-worker"
  node_template_id = var.gpu_node_template
  quantity         = var.gpu_node_count

  control_plane = false
  etcd          = false
  worker        = true

  labels = {
    "cloud.google.com/gke-accelerator" = "nvidia-l4"
    "workload-type"                    = "gpu"
  }

  taints {
    key    = "nvidia.com/gpu"
    value  = "true"
    effect = "NoSchedule"
  }
}
