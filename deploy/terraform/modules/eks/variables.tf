variable "name_prefix" {
  type = string
}

variable "kubernetes_version" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "cluster_role_arn" {
  type = string
}

variable "node_role_arn" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "node_security_group_id" {
  type = string
}

variable "node_instance_types" {
  type = list(string)
}

variable "workload_policy_arn" {
  type = string
}
