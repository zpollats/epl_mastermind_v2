# You created this budget by hand in the console. Bring it under Terraform instead of creating a second one.
# Docs: resource "aws_budgets_budget". Scroll to the Import section for the ID format.
#
# Workflow: run `terraform plan` until it says "1 to import, 0 to add, 0 to change, 0 to destroy".
# Any "change" means your block doesn't match the console yet. Fix the block, not the console.
# After the apply that imports it, you can delete the import block.

import {
  to = aws_budgets_budget.monthly
  id = "TODO" # hint: an expression works here, so build it from data.aws_caller_identity instead of pasting your account ID
}

resource "aws_budgets_budget" "monthly" {
  name         = "TODO" # must match the console name exactly
  budget_type  = "TODO"
  limit_amount = TODO   # hint: this argument is a string, and your variable is a number
  limit_unit   = "TODO"
  time_unit    = "TODO"

  # One notification block per alert you made in the console (you made three).
  notification {
    comparison_operator        = "TODO"
    threshold                  = TODO
    threshold_type             = "TODO"
    notification_type          = "TODO" # ACTUAL or FORECASTED
    subscriber_email_addresses = [var.budget_alert_email]
  }

  # TODO: notification #2 (actual cost, 100%)
  # TODO: notification #3 (forecasted cost, 100%)
}
