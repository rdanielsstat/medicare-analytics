# -----------------------------------------------------------------------------
# EPHEMERAL stack: everything the monthly run needs, destroyed after every run.
#
#   make aws-monthly MONTH=YYYY-MM   # apply -> run -> fetch -> destroy -> verify
#
# What outlives a run is managed separately in ./persistent: the dashboard
# bucket (which also holds the OpenTofu state) and the GitHub Actions role. It is referenced here as a data source and never
# created or destroyed by this stack.
# -----------------------------------------------------------------------------
terraform {
  required_version = "~> 1.12.0"

  # State lives in the dashboard bucket so a run from this machine and one
  # from GitHub Actions share it; the lock file stops them overlapping.
  backend "s3" {
    bucket       = "medicare-analytics-raw-rdaniels"
    key          = "tfstate/ephemeral.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }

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
