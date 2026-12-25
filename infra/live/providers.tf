terraform {
    required_version = "~> 1.X" # TODO: determine version to pin
    required_providers {
        aws = { source = "hashicorp/aws", version = "~> 6.0", stack = "live" }
    }
}