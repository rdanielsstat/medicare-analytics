# -------------------------
# S3 — ephemeral staging bucket for raw parquet
# -------------------------
# Redshift COPY needs the raw file in S3. It is staged here, never in the
# dashboard bucket. force_destroy lets `tofu destroy` delete it with contents.
# The raw parquet is copied to the local master folder (data/raw/enrollment)
# before teardown; see scripts/fetch_raw.py.
resource "aws_s3_bucket" "staging" {
  bucket        = "${var.project}-staging-${data.aws_caller_identity.current.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "staging" {
  bucket = aws_s3_bucket.staging.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
