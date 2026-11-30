variable "project_name" {
  description = "Project prefix for all AWS resources."
  type        = string
  default     = "autostream"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)."
  type        = string
  default     = "prod"
}

variable "aws_region" {
  description = "Target AWS region."
  type        = string
  default     = "sa-east-1"
}

variable "vpc_cidr" {
  description = "Primary CIDR block for the AutoStream VPC."
  type        = string
  default     = "10.42.0.0/16"
}

variable "availability_zones" {
  description = "Three availability zones for multi-AZ resilience across EKS, MSK, and ElastiCache."
  type        = list(string)
  default     = ["sa-east-1a", "sa-east-1b", "sa-east-1c"]
}

variable "vehicle_ingress_cidrs" {
  description = "CIDR ranges permitted to establish TLS 1.3 mTLS connections to EMQX on port 8883."
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "eks_kubernetes_version" {
  description = "Amazon EKS Kubernetes version."
  type        = string
  default     = "1.31"
}

variable "eks_node_instance_types" {
  description = "EC2 instance types for the AutoStream EKS managed node group."
  type        = list(string)
  default     = ["m6i.large"]
}

variable "msk_kafka_version" {
  description = "Apache Kafka version for Amazon MSK."
  type        = string
  default     = "3.7.x"
}

variable "msk_broker_instance_type" {
  description = "Broker instance type for Amazon MSK."
  type        = string
  default     = "kafka.m7g.large"
}

variable "redis_node_type" {
  description = "ElastiCache Redis node type for Digital Twin Shadow State."
  type        = string
  default     = "cache.r7g.large"
}

variable "enable_private_ca" {
  description = "Provision an AWS ACM Private CA for OEM X.509 per-VIN vehicle certificates."
  type        = bool
  default     = false
}
