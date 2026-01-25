# Terraform Variables for Real-time Data Pipeline

variable "aws_region" {
  description = "AWS region to deploy resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Environment name (dev, staging, production)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "production"], var.environment)
    error_message = "Environment must be dev, staging, or production."
  }
}

variable "vpc_cidr" {
  description = "CIDR block for VPC"
  type        = string
  default     = "10.0.0.0/16"
}

# MSK (Kafka) Variables
variable "msk_instance_type" {
  description = "Instance type for MSK brokers"
  type        = string
  default     = "kafka.m5.large"
}

variable "msk_broker_count" {
  description = "Number of MSK brokers (should be multiple of AZs)"
  type        = number
  default     = 3
}

variable "msk_ebs_volume_size" {
  description = "EBS volume size in GB for each broker"
  type        = number
  default     = 100
}

# EMR (Spark) Variables
variable "emr_master_instance_type" {
  description = "Instance type for EMR master node"
  type        = string
  default     = "m5.xlarge"
}

variable "emr_core_instance_type" {
  description = "Instance type for EMR core nodes"
  type        = string
  default     = "m5.xlarge"
}

variable "emr_core_instance_count" {
  description = "Number of EMR core instances"
  type        = number
  default     = 2
}

# ElastiCache (Redis) Variables
variable "redis_node_type" {
  description = "Node type for ElastiCache Redis"
  type        = string
  default     = "cache.r6g.large"
}

variable "redis_num_cache_clusters" {
  description = "Number of cache clusters (nodes) for Redis"
  type        = number
  default     = 2
}

# Monitoring
variable "alarm_sns_topic_arn" {
  description = "SNS topic ARN for CloudWatch alarms"
  type        = string
  default     = ""
}

# Sizing presets for different environments
locals {
  environment_configs = {
    dev = {
      msk_instance_type        = "kafka.t3.small"
      msk_broker_count         = 2
      msk_ebs_volume_size      = 50
      emr_master_instance_type = "m5.xlarge"
      emr_core_instance_type   = "m5.large"
      emr_core_instance_count  = 1
      redis_node_type          = "cache.t3.medium"
      redis_num_cache_clusters = 1
    }
    staging = {
      msk_instance_type        = "kafka.m5.large"
      msk_broker_count         = 3
      msk_ebs_volume_size      = 100
      emr_master_instance_type = "m5.xlarge"
      emr_core_instance_type   = "m5.xlarge"
      emr_core_instance_count  = 2
      redis_node_type          = "cache.r6g.large"
      redis_num_cache_clusters = 2
    }
    production = {
      msk_instance_type        = "kafka.m5.2xlarge"
      msk_broker_count         = 6
      msk_ebs_volume_size      = 500
      emr_master_instance_type = "m5.2xlarge"
      emr_core_instance_type   = "m5.2xlarge"
      emr_core_instance_count  = 4
      redis_node_type          = "cache.r6g.xlarge"
      redis_num_cache_clusters = 3
    }
  }
}
