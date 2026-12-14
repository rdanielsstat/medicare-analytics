variable "aws_region" {
  description = "AWS region to deploy resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}

variable "project" {
  description = "Project name used for resource naming"
  type        = string
  default     = "medicare-analytics"
}

# -------------------------
# S3
# -------------------------
variable "dashboard_bucket_name" {
  description = "Persistent bucket the dashboard reads (managed in ./persistent)"
  type        = string
  default     = "medicare-analytics-raw-rdaniels"
}

# -------------------------
# Redshift Serverless
# -------------------------
variable "redshift_admin_username" {
  description = "Redshift Serverless admin username"
  type        = string
}

variable "redshift_admin_password" {
  description = "Redshift admin password: 8-64 chars, upper, lower, digit; no ' \" \\ / @ or spaces"
  type        = string
  sensitive   = true
}

variable "redshift_database_name" {
  description = "Name of the Redshift database"
  type        = string
  default     = "medicare_db"
}

# 4 RPU is the smallest Redshift Serverless allows (it supports up to 32 TB of
# managed storage). Billing is per second of query time, so a smaller base
# lowers the hourly rate; this workload just runs a little longer.
variable "redshift_base_capacity" {
  description = "Base RPU capacity for Redshift Serverless (minimum 4)"
  type        = number
  default     = 4
}

# -------------------------
# EC2 / Airflow
# -------------------------
variable "ec2_instance_type" {
  description = "EC2 instance type for Airflow"
  type        = string
  default     = "t3.large"
}

# Pinned on purpose: a moving "latest" AMI is one less thing that changes
# between runs. Bump deliberately: `make aws-latest-ami` prints the newest one.
variable "ec2_ami_id" {
  description = "Amazon Linux 2023 x86_64 AMI (us-east-1)"
  type        = string
  default     = "ami-0f293769d5acd59b0" # al2023-ami-2023.12.20261211.0-kernel-6.1-x86_64
}

variable "ssh_public_key_path" {
  description = "Path to the public key for the EC2 key pair (e.g. ~/.ssh/medicare-analytics-dev.pub)"
  type        = string
}

variable "allowed_ssh_cidr" {
  description = "Your IP in CIDR notation, allowed to reach SSH and the Airflow UI/API (e.g. 1.2.3.4/32)"
  type        = string
}

variable "airflow_admin_password" {
  description = "Password for the Airflow 'admin' user (UI and REST API); no single quotes"
  type        = string
  sensitive   = true
}

variable "git_repo_url" {
  description = "Repository the EC2 instance clones at boot"
  type        = string
  default     = "https://github.com/rdanielsstat/medicare-analytics.git"
}

variable "git_ref" {
  description = "Branch or tag the EC2 instance checks out. Must be pushed before apply."
  type        = string
  default     = "main"
}

variable "max_instance_hours" {
  description = "Safety net: the instance terminates itself after this many hours"
  type        = number
  default     = 8
}

# Pinned tool versions installed at boot (compose v5.7.1 was current for the
# last successful run on 2026-11-14; buildx v0.20.0 likewise)
variable "docker_compose_version" {
  type    = string
  default = "v5.7.1"
}

variable "docker_buildx_version" {
  type    = string
  default = "v0.20.0"
}
