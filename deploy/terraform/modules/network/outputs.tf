output "vpc_id" {
  value = aws_vpc.this.id
}

output "public_subnet_ids" {
  value = aws_subnet.public[*].id
}

output "private_subnet_ids" {
  value = aws_subnet.private[*].id
}

output "eks_nodes_sg_id" {
  value = aws_security_group.eks_nodes.id
}

output "msk_sg_id" {
  value = aws_security_group.msk.id
}

output "redis_sg_id" {
  value = aws_security_group.redis.id
}
