provider "aws" {
  region = "eu-north-1"

  allowed_account_ids = ["000000000000"]

  default_tags {
    tags = {
      Project     = "CDEBite"
      ManagedBy   = "Terraform"
      Environment = "shared"
      Component   = "StateManagement"
    }
  }
}