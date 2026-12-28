terraform {
  backend "s3" {
    key          = "live/terraform.tfstate"
    region       = "us-west-2"
    use_lockfile = true 
    encrypt      = true
  }
}
