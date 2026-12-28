terraform {
  required_version = "~> 1.17.3" # same pin as bootstrap/

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      project    = var.project
      repo       = "zpollats/epl_mastermind_v2"
      managed_by = "terraform"
      stack      = "live"
    }
  }
}

# Account ID for names and ARNs, so it is never hard-coded in this public repo.
data "aws_caller_identity" "current" {}
