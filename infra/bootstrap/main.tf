terraform {
    required_version = "~> 1.X" # TODO: determine version to pin
    required_providers {
        aws = { source = "hashicorp/aws", version = "~> 6.0" }
    }
}

provider "aws" {
    region = "us-west-2"
    default_tags {
        tags = { project = "epl-mastermind", managed_by = "terraform", stack = "bootstrap" }
    }
}

resource "aws_s3_bucket" "tf_state" {
    bucket = "TODO" # must be globally unique.account-ID suffix or random_id suffix
    lifecycle { prevent_destroy = true } # TODO: be able to explain why this belongs here and not on most resources
}

# TODO: aws_s3_bucket_versioning                             - why: roll back a corrupted or bad state write
# TODO: aws_s3_bucket_server_side_encryption_configuration   - SSE-S3 (AES256). State can contain secrets
# TODO: aws_s3_bucket_public_access_block                    - all four settings true
# TODO (stretch): aws_s3_bucket_policy denying requests where aws:SecureTransport = False

output "state_bucket" { value = aws_s3_bucket.tf_state.bucket }