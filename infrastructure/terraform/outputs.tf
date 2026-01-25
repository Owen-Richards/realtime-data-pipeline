# Terraform Outputs for Real-time Data Pipeline

# VPC Outputs
output "vpc_id" {
  description = "The ID of the VPC"
  value       = module.vpc.vpc_id
}

output "private_subnets" {
  description = "List of private subnet IDs"
  value       = module.vpc.private_subnets
}

output "public_subnets" {
  description = "List of public subnet IDs"
  value       = module.vpc.public_subnets
}

# MSK Outputs
output "msk_cluster_arn" {
  description = "ARN of the MSK cluster"
  value       = aws_msk_cluster.main.arn
}

output "msk_bootstrap_brokers" {
  description = "Plaintext connection string for MSK brokers"
  value       = aws_msk_cluster.main.bootstrap_brokers
  sensitive   = true
}

output "msk_bootstrap_brokers_tls" {
  description = "TLS connection string for MSK brokers"
  value       = aws_msk_cluster.main.bootstrap_brokers_tls
  sensitive   = true
}

output "msk_zookeeper_connect_string" {
  description = "Zookeeper connection string"
  value       = aws_msk_cluster.main.zookeeper_connect_string
  sensitive   = true
}

# EMR Outputs
output "emr_cluster_id" {
  description = "ID of the EMR cluster"
  value       = aws_emr_cluster.main.id
}

output "emr_master_public_dns" {
  description = "Public DNS of the EMR master node"
  value       = aws_emr_cluster.main.master_public_dns
}

# Redis Outputs
output "redis_endpoint" {
  description = "Primary endpoint of the Redis cluster"
  value       = aws_elasticache_replication_group.main.primary_endpoint_address
}

output "redis_port" {
  description = "Port number for Redis"
  value       = aws_elasticache_replication_group.main.port
}

# S3 Outputs
output "delta_lake_bucket" {
  description = "Name of the Delta Lake S3 bucket"
  value       = aws_s3_bucket.delta_lake.id
}

output "checkpoints_bucket" {
  description = "Name of the checkpoints S3 bucket"
  value       = aws_s3_bucket.checkpoints.id
}

# ECS Outputs
output "ecs_cluster_name" {
  description = "Name of the ECS cluster"
  value       = aws_ecs_cluster.main.name
}

output "ecs_cluster_arn" {
  description = "ARN of the ECS cluster"
  value       = aws_ecs_cluster.main.arn
}

# Connection Strings (for application configuration)
output "application_config" {
  description = "Application configuration values"
  value = {
    kafka_bootstrap_servers = aws_msk_cluster.main.bootstrap_brokers
    redis_host              = aws_elasticache_replication_group.main.primary_endpoint_address
    redis_port              = aws_elasticache_replication_group.main.port
    delta_lake_path         = "s3://${aws_s3_bucket.delta_lake.id}"
    checkpoint_path         = "s3://${aws_s3_bucket.checkpoints.id}"
  }
  sensitive = true
}

# Cost Estimation Info
output "estimated_monthly_cost" {
  description = "Estimated monthly cost breakdown (USD)"
  value = {
    note = "Estimates based on us-east-1 pricing. Actual costs may vary."
    msk = {
      description  = "${var.msk_broker_count}x ${var.msk_instance_type} brokers + ${var.msk_ebs_volume_size}GB storage each"
      broker_hours = "${var.msk_broker_count} * 730 hours"
      storage_gb   = "${var.msk_broker_count * var.msk_ebs_volume_size} GB"
    }
    emr = {
      description    = "1x ${var.emr_master_instance_type} master + ${var.emr_core_instance_count}x ${var.emr_core_instance_type} core"
      instance_hours = "(1 + ${var.emr_core_instance_count}) * 730 hours"
    }
    redis = {
      description = "${var.redis_num_cache_clusters}x ${var.redis_node_type}"
      node_hours  = "${var.redis_num_cache_clusters} * 730 hours"
    }
  }
}
