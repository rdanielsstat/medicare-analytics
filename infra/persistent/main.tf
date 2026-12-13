# -----------------------------------------------------------------------------
# PERSISTENT stack: the dashboard bucket and nothing else.
#
# This is the only AWS resource that survives between monthly runs. It holds
# exactly two objects, the CSVs the Streamlit dashboard reads:
#   exports/mart_enrollment_national/enrollment_national.csv
#   exports/mart_enrollment_by_state/enrollment_by_state.csv
#
# Everything else lives in the EPHEMERAL stack in ../ (infra/) and is destroyed
# after every run. Never run `tofu destroy` here.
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
      Project   = "medicare-analytics"
      Lifecycle = "persistent"
      ManagedBy = "opentofu"
    }
  }
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "dashboard_bucket_name" {
  description = "Existing S3 bucket the Streamlit dashboard reads its CSVs from"
  type        = string
  default     = "medicare-analytics-raw-rdaniels"
}
