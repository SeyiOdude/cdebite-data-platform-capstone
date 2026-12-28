terraform {
  backend "s3" {
    bucket = "cdebite-terraform-state-000000000000"
    key    = "dev/terraform.tfstate"
    region = "eu-north-1"

    encrypt             = true
    use_lockfile        = true
    allowed_account_ids = ["000000000000"]
  }
}