variable "cluster_name"    { type = string }
variable "rancher_api_url" { type = string }
variable "rancher_token"   { type = string; sensitive = true }
variable "node_template"   { type = string }
variable "cpu_node_count"  { type = number; default = 10 }
