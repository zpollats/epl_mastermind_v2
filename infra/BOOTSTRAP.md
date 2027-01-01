# Infrastructure bootstrap

This folder contains all infrastructure as code files using Terraform. The folder has two main sub-directories: bootstrap and live. Bootstrap creates the state bucket and the creation of a local state file. Live holds all the infrastructure apart from the state bucket. 

## Manual steps (before Terraform existed)

Before any Terraform IaC was set up, I created a new Identity Center within AWS as the root user. New administrator group created with a new user assigned into this group. I also created a monthly budget with 3 alerts. This had to happen before Terraform, so Terraform can have credentials. 

## Local CLI Access

- `aws configure sso`
- `export AWS_PROFILE=epl-admin`
- `aws sso login`.

## The state bootstrap

- 'bootstrap/' uses local for state because a bucket does not exist yet. 'live/' uses S3 because remote state is durable (versioned), locked (two applies cannot run at once), and shared (CI can read it as the project progresses).
- If `bootstrap/terraform.tfstate` is lost, a simple import will restore it because the bucket name is deterministic (project + account ID).
- The state bucket has prevent_destroy = true, so that any plan that intends to destroy the bucket will be refused at the plan stage.
- block_public_acls prevents PUT calls if the specified ACL allows public access. block_public_policy prevents S3 PUT calls if the specified bucket policy allows public access. ignore_public_acls causes S3 to ignore any public ACLs. restrict_public_buckets allows only the bucket owner and AWS services access to the bucket if it has a public policy.

## How to run

```bash
# 1. once, ever
cd infra/bootstrap && terraform init && terraform plan && terraform apply

# 2. every time after
cd infra/live
cp backend.hcl.example backend.hcl            # fill in the bucket name from step 1
cp terraform.tfvars.example terraform.tfvars  # fill in your email
terraform init -backend-config=backend.hcl
terraform plan
```
