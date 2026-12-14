# The bucket predates this stack, so it is adopted with import blocks rather
# than created. Imports are idempotent: once in state they are no-ops.
import {
  to = aws_s3_bucket.dashboard
  id = var.dashboard_bucket_name
}

import {
  to = aws_s3_bucket_public_access_block.dashboard
  id = var.dashboard_bucket_name
}

import {
  to = aws_s3_bucket_versioning.dashboard
  id = var.dashboard_bucket_name
}

import {
  to = aws_s3_bucket_lifecycle_configuration.dashboard
  id = var.dashboard_bucket_name
}

import {
  to = aws_s3_bucket_server_side_encryption_configuration.dashboard
  id = var.dashboard_bucket_name
}

resource "aws_s3_bucket" "dashboard" {
  bucket = var.dashboard_bucket_name

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "dashboard" {
  bucket = aws_s3_bucket.dashboard.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Versioning is suspended so overwriting the monthly CSVs does not pile up
# hidden old versions (a bucket that was ever versioned cannot go back to
# unversioned). scripts/monthly.py purges any that remain. Deletes still leave
# delete markers, including one each time OpenTofu releases its state lock.
resource "aws_s3_bucket_versioning" "dashboard" {
  bucket = aws_s3_bucket.dashboard.id

  versioning_configuration {
    status = "Suspended"
  }
}

# Backstop only: scripts/monthly.py already purges everything except the
# current CSVs and the OpenTofu state. This catches anything that slips through,
# including lock delete markers left by OpenTofu commands run between batches.
resource "aws_s3_bucket_lifecycle_configuration" "dashboard" {
  bucket = aws_s3_bucket.dashboard.id

  rule {
    id     = "purge-noncurrent"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 1
    }

    expiration {
      expired_object_delete_marker = true
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "dashboard" {
  bucket = aws_s3_bucket.dashboard.id

  rule {
    blocked_encryption_types = ["SSE-C"]

    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

output "dashboard_bucket_name" {
  value = aws_s3_bucket.dashboard.bucket
}

output "dashboard_bucket_arn" {
  value = aws_s3_bucket.dashboard.arn
}
