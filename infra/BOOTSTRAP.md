# Infrastructure bootstrap

This folder contains all infrastructure as code files using Terraform. The folder has two main sub-directories: bootstrap and live. Bootstrap handles the initial Terraform set up and the creation of a local state file. Live handles the data that will be ingested during an actual pipeline run. 

## Manual steps (before Terraform existed)

Before any Terraform IaC was set up, I created a new Identity Center within AWS as the root user. New administrator group created with a new user assigned into this group. I also created a monthly budget with 3 alerts.

## The state bootstrap

- 'bootstrap/' uses local for state to prevent a permanently lost state for the IaC initial set up. 'live/' uses S3 because all the data ingested during pipeline runs will use S3 for storage.
- If `bootstrap/terraform.tfstate` is lost, a simple import will restore it.
- The state bucket has prevent_destroy = true, so that a 'terraform destroy' will not delete any state information.
- block_public_acls prevents PUT calls fail if the specified ACL allows public access. block_public_policy prevents S3 PUT calls if the specified bucket policy allows public access. ignore_public_acls causes S3 to ignore any public ACLs. restrict_public_buckets allows only the bucket owner and AWS services access to the bucket if it has a public policy.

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
