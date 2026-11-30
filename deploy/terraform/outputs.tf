output "vpc_id" {
  description = "AutoStream VPC ID."
  value       = module.network.vpc_id
}

output "eks_cluster_name" {
  description = "Amazon EKS cluster name hosting EMQX and AutoStream Go microservices."
  value       = module.eks.cluster_name
}

output "eks_cluster_endpoint" {
  description = "Amazon EKS Kubernetes API endpoint."
  value       = module.eks.cluster_endpoint
}

output "eks_workload_role_arn" {
  description = "IRSA IAM Role ARN for AutoStream Go microservices."
  value       = module.eks.workload_role_arn
}

output "msk_bootstrap_brokers_sasl_iam" {
  description = "Amazon MSK TLS/IAM bootstrap brokers for Kafka clients."
  value       = module.msk.bootstrap_brokers_sasl_iam
}

output "redis_primary_endpoint" {
  description = "ElastiCache Redis primary endpoint for Digital Twin Shadow State."
  value       = module.elasticache.primary_endpoint_address
}

output "kms_key_arn" {
  description = "Customer-managed KMS key ARN encrypting EKS secrets, MSK, and ElastiCache."
  value       = module.security.kms_key_arn
}

output "private_ca_arn" {
  description = "ACM Private CA ARN for OEM per-VIN X.509 certificates (when enabled)."
  value       = module.security.private_ca_arn
}
