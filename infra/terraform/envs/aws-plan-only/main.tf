# PLAN-ONLY. Shows what the module would create, without an AWS account: the keys are fake and the
# provider is told not to call AWS. A real `apply` needs an AWS account with a payment card.
terraform {
  required_version = ">= 1.17.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
  }
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "plan-only"
  secret_key                  = "plan-only"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
}

module "lakehouse" {
  source             = "../../modules/lakehouse_aws"
  environment        = "dev"
  account_id         = "123456789012"
  region             = "us-east-1"
  availability_zones = ["us-east-1a", "us-east-1b"]
}
