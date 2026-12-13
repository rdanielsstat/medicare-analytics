# -------------------------
# Outputs (read by scripts/ via `tofu output -json`)
# -------------------------
output "dashboard_bucket_name" {
  value = data.aws_s3_bucket.dashboard.bucket
}

output "staging_bucket_name" {
  value = aws_s3_bucket.staging.bucket
}

output "redshift_workgroup_endpoint" {
  value = aws_redshiftserverless_workgroup.main.endpoint
}

output "redshift_database_name" {
  value = var.redshift_database_name
}

output "ec2_instance_id" {
  value = aws_instance.airflow.id
}

output "ec2_public_ip" {
  value = aws_eip.airflow.public_ip
}

output "ec2_ssh_command" {
  description = "SSH is optional now (debugging only)"
  value       = "ssh -i <your private key> ec2-user@${aws_eip.airflow.public_ip}"
}

output "airflow_ui_url" {
  value = "http://${aws_eip.airflow.public_ip}:8080"
}

output "airflow_admin_password" {
  value     = var.airflow_admin_password
  sensitive = true
}
