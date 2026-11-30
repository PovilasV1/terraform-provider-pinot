# Pinot user example
resource "pinot_user" "user_broker" {
  username    = "user"
  component   = "BROKER"
  role        = "USER"
  permissions = ["READ"]

  # Write-only (Terraform 1.11+): never stored in state. Bump the version to
  # apply a new password.
  password_wo         = var.user_broker_password
  password_wo_version = 1
}
