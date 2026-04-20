output "cluster_id" {
  value = rancher2_cluster.ai_caller.id
}

output "kubeconfig_path" {
  value = local_file.kubeconfig.filename
}
