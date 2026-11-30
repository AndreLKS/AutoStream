output "kms_key_arn" {
  value = aws_kms_key.platform.arn
}

output "eks_cluster_role_arn" {
  value = aws_iam_role.eks_cluster.arn
}

output "eks_node_role_arn" {
  value = aws_iam_role.eks_nodes.arn
}

output "workload_policy_arn" {
  value = aws_iam_policy.workloads.arn
}

output "private_ca_arn" {
  value = length(aws_acmpca_certificate_authority.vehicle_ca) > 0 ? aws_acmpca_certificate_authority.vehicle_ca[0].arn : null
}
