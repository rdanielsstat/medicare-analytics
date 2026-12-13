# -------------------------
# EC2 — Airflow instance (self-bootstrapping)
# -------------------------
# Everything the instance needs is rendered into user_data, so after
# `tofu apply` it installs pinned tooling, clones the repo, writes .env and
# starts Airflow on its own. No SSH, no hand-edited .env, no UI variables.

locals {
  # Non-generated settings for the instance's .env. Values are single-quoted
  # so docker compose does not interpolate `$` inside them. Secrets that only
  # need to exist on the box (Postgres password, Fernet key, webserver secret)
  # are generated at boot instead.
  env_file = join("\n", [
    "POSTGRES_USER='airflow'",
    "POSTGRES_DB='medicare_db'",
    "AIRFLOW_ADMIN_PASSWORD='${var.airflow_admin_password}'",
    "AWS_REGION='${var.aws_region}'",
    "S3_STAGING_BUCKET='${aws_s3_bucket.staging.bucket}'",
    "S3_DASHBOARD_BUCKET='${data.aws_s3_bucket.dashboard.bucket}'",
    "REDSHIFT_HOST='${aws_redshiftserverless_workgroup.main.endpoint[0].address}'",
    "REDSHIFT_ADMIN_USER='${var.redshift_admin_username}'",
    "REDSHIFT_ADMIN_PASSWORD='${var.redshift_admin_password}'",
    "REDSHIFT_WORKGROUP='${aws_redshiftserverless_workgroup.main.workgroup_name}'",
    "REDSHIFT_DATABASE='${var.redshift_database_name}'",
    "REDSHIFT_IAM_ROLE='${aws_iam_role.redshift_s3_role.arn}'",
    "",
  ])
}

resource "aws_instance" "airflow" {
  ami                    = var.ec2_ami_id
  instance_type          = var.ec2_instance_type
  key_name               = aws_key_pair.airflow.key_name
  subnet_id              = aws_subnet.public_a.id
  vpc_security_group_ids = [aws_security_group.airflow_ec2.id]
  iam_instance_profile   = aws_iam_instance_profile.ec2_airflow_profile.name

  # Safety net with the shutdown timer in bootstrap.sh.tftpl: if a run is
  # abandoned, the instance terminates itself after max_instance_hours.
  instance_initiated_shutdown_behavior = "terminate"

  # Containers reach the instance role through IMDSv2; hop limit 2 is required
  # for requests coming from inside Docker's bridge network.
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_size           = 30 # GB
    volume_type           = "gp3"
    encrypted             = true
    delete_on_termination = true
    tags = {
      Name      = "${var.project}-airflow-root"
      Project   = "medicare-analytics"
      Lifecycle = "ephemeral"
    }
  }

  user_data = templatefile("${path.module}/bootstrap.sh.tftpl", {
    compose_version = var.docker_compose_version
    buildx_version  = var.docker_buildx_version
    git_repo_url    = var.git_repo_url
    git_ref         = var.git_ref
    max_minutes     = var.max_instance_hours * 60
    env_b64         = base64encode(local.env_file)
  })
  user_data_replace_on_change = true

  tags = {
    Name = "${var.project}-airflow"
  }
}

# Elastic IP — stable public IP for the life of the run
resource "aws_eip" "airflow" {
  instance = aws_instance.airflow.id
  domain   = "vpc"

  tags = {
    Name = "${var.project}-airflow-eip"
  }
}
