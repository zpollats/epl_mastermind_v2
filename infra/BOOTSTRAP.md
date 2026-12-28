# Infrastructure bootstrap

TODO: one paragraph. What this folder contains and the order things were created in.

## Manual steps (before Terraform existed)

TODO: the step 1 list (root lockdown, billing access for IAM, Identity Center, Admins group,
AdministratorAccess permission set, budget). For each step, say why it was done by hand.

## Local CLI access

TODO: `aws configure sso`, the `epl-admin` profile, `export AWS_PROFILE=epl-admin`, `aws sso login`.

## The state bootstrap

TODO: answer these in your own words:
- Why does `bootstrap/` keep local state while `live/` uses S3?
- What happens if `bootstrap/terraform.tfstate` is lost, and how do you recover? (hint: import)
- Why prevent_destroy on the state bucket?
- What do the four public access block settings each do?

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
