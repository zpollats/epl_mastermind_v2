output "state_bucket" {
  description = "Name of Terraform's state bucket."
  value       = local.state_bucket_name
}

# QUESTION: live/ needs this value for its backend. Why can't live/backend.tf just reference it,
# or read it with a variable? Hint: what has to exist before Terraform can read state at all?
