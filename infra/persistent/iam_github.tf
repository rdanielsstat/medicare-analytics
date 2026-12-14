# -----------------------------------------------------------------------------
# GitHub Actions access for .github/workflows/monthly.yml
#
# The workflow signs in with GitHub's OIDC token and assumes this role, so no
# AWS keys are stored in GitHub. Only workflows on the main branch of
# var.github_repository can assume it. The role can manage the project's own
# resources (names starting with medicare-analytics-) and nothing else in IAM.
# -----------------------------------------------------------------------------
locals {
  deploy_role_name = "medicare-analytics-github-actions"
}

# An AWS account has one GitHub OIDC provider, often shared by several
# projects, so this stack reads it rather than owning it. If your account has
# none yet, create it once (it is free):
#   aws iam create-open-id-connect-provider \
#     --url https://token.actions.githubusercontent.com --client-id-list sts.amazonaws.com
data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

data "aws_iam_policy_document" "github_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [data.aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:${var.github_repository}:ref:refs/heads/main"]
    }
  }
}

resource "aws_iam_role" "github_actions" {
  name                 = local.deploy_role_name
  description          = "Assumed by the monthly GitHub Actions workflow to build, run and destroy the ephemeral stack"
  assume_role_policy   = data.aws_iam_policy_document.github_trust.json
  max_session_duration = 14400 # 4 hours: a full run takes about 1 hour
}

data "aws_iam_policy_document" "github_actions" {
  # The ephemeral stack: VPC, EC2, Elastic IP, key pair, Redshift Serverless
  statement {
    sid       = "EphemeralCompute"
    actions   = ["ec2:*", "redshift-serverless:*", "tag:GetResources", "sts:GetCallerIdentity"]
    resources = ["*"]
  }

  # Redshift Serverless needs its service-linked role (created once per account)
  statement {
    sid       = "RedshiftServiceLinkedRole"
    actions   = ["iam:CreateServiceLinkedRole"]
    resources = ["*"]
    condition {
      test     = "StringLike"
      variable = "iam:AWSServiceName"
      values   = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"]
    }
  }

  # Project buckets only: the staging bucket, and the dashboard bucket with the
  # CSVs and the OpenTofu state. Other buckets in the account are untouched.
  statement {
    sid     = "ProjectBuckets"
    actions = ["s3:*"]
    resources = [
      "arn:aws:s3:::medicare-analytics-*",
      "arn:aws:s3:::medicare-analytics-*/*",
    ]
  }
  statement {
    sid       = "ListBuckets"
    actions   = ["s3:ListAllMyBuckets"]
    resources = ["*"]
  }

  # The ephemeral stack's own roles and instance profile
  statement {
    sid     = "ProjectIam"
    actions = ["iam:*"]
    resources = [
      "arn:aws:iam::*:role/medicare-analytics-*",
      "arn:aws:iam::*:instance-profile/medicare-analytics-*",
    ]
  }
  statement {
    sid       = "IamList"
    actions   = ["iam:ListRoles", "iam:ListInstanceProfiles"]
    resources = ["*"]
  }

  # ...but never this role or the OIDC provider themselves
  statement {
    sid    = "ProtectDeployAccess"
    effect = "Deny"
    actions = [
      "iam:Delete*", "iam:Update*", "iam:Put*", "iam:Attach*", "iam:Detach*",
      "iam:Tag*", "iam:Untag*", "iam:Create*", "iam:Add*", "iam:Remove*",
    ]
    resources = [
      aws_iam_role.github_actions.arn,
      data.aws_iam_openid_connect_provider.github.arn,
    ]
  }
}

resource "aws_iam_role_policy" "github_actions" {
  name   = "medicare-analytics-monthly-run"
  role   = aws_iam_role.github_actions.id
  policy = data.aws_iam_policy_document.github_actions.json
}

output "github_actions_role_arn" {
  description = "Set as the AWS_DEPLOY_ROLE_ARN repository variable in GitHub"
  value       = aws_iam_role.github_actions.arn
}
