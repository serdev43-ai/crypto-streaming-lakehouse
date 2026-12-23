# Applies the module to the AWS Emulator that `make tf-emulator` starts on this machine.
# The address is hard-coded and the account is 000000000000: this directory cannot touch AWS.
terraform {
  required_version = ">= 1.17.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
  }
}

locals {
  emulator = "https://127.0.0.1:9297"
}

provider "aws" {
  region                      = "us-east-1"
  skip_credentials_validation = true
  skip_requesting_account_id  = false # Glue names contain it; the emulator's STS answers
  skip_metadata_api_check     = true
  skip_region_validation      = true
  s3_use_path_style           = true
  insecure                    = true # the emulator's certificate has no 000000000000.localhost; loopback only

  endpoints {
    athena        = local.emulator
    ec2           = local.emulator
    emrserverless = local.emulator
    glue          = local.emulator
    iam           = local.emulator
    kafka         = local.emulator
    logs          = local.emulator
    s3            = local.emulator
    # Bucket tags. Easy to miss: without this line the calls go to AWS. The provider puts the
    # account id in front of the host; <anything>.localhost is this machine, <anything>.127.0.0.1 is not.
    s3control = "https://localhost:9297"
    sts       = local.emulator
  }
}

module "lakehouse" {
  source             = "../../modules/lakehouse_aws"
  environment        = "emulator"
  account_id         = "000000000000"
  region             = "us-east-1"
  availability_zones = ["us-east-1a", "us-east-1b"]
  force_destroy      = true
}
