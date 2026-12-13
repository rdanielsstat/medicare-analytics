# -------------------------
# EC2 key pair — created from your local public key, destroyed with the stack
# -------------------------
resource "aws_key_pair" "airflow" {
  key_name   = "${var.project}-key"
  public_key = file(pathexpand(var.ssh_public_key_path))
}
