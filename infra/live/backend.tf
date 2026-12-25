terraform {
    backend "s3" {
        key            = "live/terraform.tfstate"
        region         = "us-west-2"
        use_lockfile   = true # S3-native locking
        encrypt        = true
    }
}