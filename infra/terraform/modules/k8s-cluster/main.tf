terraform {
  required_providers {
    rancher2 = {
      source  = "rancher/rancher2"
      version = "~> 4.1"
    }
  }
}

resource "rancher2_cluster" "ai_caller" {
  name        = var.cluster_name
  description = "AI Caller production cluster (bare metal via Rancher RKE2)"

  rke2_config {
    version = "v1.29.4+rke2r1"

    upgrade_strategy {
      worker_concurrency        = "10%"
      worker_drain_input {
        ignore_daemon_sets  = true
        delete_local_data   = true
        grace_period        = 60
        timeout             = 120
      }
    }
  }
}

resource "rancher2_node_pool" "cpu_workers" {
  cluster_id       = rancher2_cluster.ai_caller.id
  name             = "cpu-workers"
  hostname_prefix  = "cpu-worker"
  node_template_id = var.node_template
  quantity         = var.cpu_node_count

  control_plane = false
  etcd          = false
  worker        = true
}

resource "rancher2_node_pool" "control_plane" {
  cluster_id       = rancher2_cluster.ai_caller.id
  name             = "control-plane"
  hostname_prefix  = "ctrl-plane"
  node_template_id = var.node_template
  quantity         = 3

  control_plane = true
  etcd          = true
  worker        = false
}

# Write kubeconfig to a temp file for other providers to consume
resource "local_file" "kubeconfig" {
  content         = rancher2_cluster.ai_caller.kube_config
  filename        = "${path.module}/output/kubeconfig.yaml"
  file_permission = "0600"
}
