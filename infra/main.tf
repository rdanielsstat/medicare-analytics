# -----------------------------------------------------------------------------
# EPHEMERAL stack: everything the monthly run needs, destroyed after every run.
#
#   make aws-monthly MONTH=YYYY-MM   # apply -> run -> fetch -> destroy -> verify
#
# The only AWS resource that outlives a run is the dashboard bucket, managed
# separately in ./persistent. It is referenced here as a data source and never
# created or destroyed by this stack.
# -----------------------------------------------------------------------------
terraform {
  required_version = "~> 1.12.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.35"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "medicare-analytics"
      Lifecycle   = "ephemeral"
      Environment = var.environment
      ManagedBy   = "opentofu"
    }
  }
}

data "aws_caller_identity" "current" {}

# Persistent bucket (see ./persistent). Read-only reference.
data "aws_s3_bucket" "dashboard" {
  bucket = var.dashboard_bucket_name
}
