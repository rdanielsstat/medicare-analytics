# -----------------------------------------------------------------------------
# PERSISTENT stack: what survives between monthly runs.
#
#   - The dashboard bucket. It holds the three CSVs the Streamlit dashboard
#     reads, plus the OpenTofu state of both stacks under tfstate/:
#       exports/mart_enrollment_national/enrollment_national.csv
#       exports/mart_enrollment_by_state/enrollment_by_state.csv
#       exports/mart_enrollment_by_county/enrollment_by_county.csv
#       tfstate/ephemeral.tfstate, tfstate/persistent.tfstate
#   - The role the monthly workflow assumes through the account's GitHub OIDC provider
#     (iam_github.tf). IAM is free, and no AWS keys are stored in GitHub.
#
# Everything else lives in the EPHEMERAL stack in ../ (infra/) and is destroyed
# after every run. Never run `tofu destroy` here.
# -----------------------------------------------------------------------------
terraform {
  required_version = "~> 1.12.0"

  backend "s3" {
    bucket       = "medicare-analytics-raw-rdaniels"
    key          = "tfstate/persistent.tfstate"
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

variable "github_repository" {
  description = "owner/name of the GitHub repository whose main branch may run the monthly workflow"
  type        = string
  default     = "rdanielsstat/medicare-analytics"
}
