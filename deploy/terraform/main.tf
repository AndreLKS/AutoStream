locals {
  name_prefix = "${var.project_name}-${var.environment}"
}

module "network" {
  source = "./modules/network"

  name_prefix           = local.name_prefix
  vpc_cidr              = var.vpc_cidr
  availability_zones    = var.availability_zones
  vehicle_ingress_cidrs = var.vehicle_ingress_cidrs
}

module "security" {
  source = "./modules/security"

  name_prefix       = local.name_prefix
  enable_private_ca = var.enable_private_ca
}

module "eks" {
  source = "./modules/eks"

  name_prefix            = local.name_prefix
  kubernetes_version     = var.eks_kubernetes_version
  vpc_id                 = module.network.vpc_id
  private_subnet_ids     = module.network.private_subnet_ids
  cluster_role_arn       = module.security.eks_cluster_role_arn
  node_role_arn          = module.security.eks_node_role_arn
  kms_key_arn            = module.security.kms_key_arn
  node_security_group_id = module.network.eks_nodes_sg_id
  node_instance_types    = var.eks_node_instance_types
  workload_policy_arn    = module.security.workload_policy_arn
}

module "msk" {
  source = "./modules/msk"

  name_prefix          = local.name_prefix
  kafka_version        = var.msk_kafka_version
  broker_instance_type = var.msk_broker_instance_type
  private_subnet_ids   = module.network.private_subnet_ids
  security_group_id    = module.network.msk_sg_id
  kms_key_arn          = module.security.kms_key_arn
}

module "elasticache" {
  source = "./modules/elasticache"

  name_prefix        = local.name_prefix
  node_type          = var.redis_node_type
  private_subnet_ids = module.network.private_subnet_ids
  security_group_id  = module.network.redis_sg_id
  kms_key_arn        = module.security.kms_key_arn
}
