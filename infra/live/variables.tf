variable "region" {
  description = "AWS region used for project."
  type        = string
  default     = "us-west-2"
}

variable "project" {
  description = "Project name. Used throughout infrastructure build for naming conventions."
  type        = string
  default     = "epl-mastermind" 

  # 1. Length, allowed characters, and start/end rules
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,40}[a-z0-9]$", var.project))
    error_message = "Project name must be 1-40 characters long, contain only lowercase letters, numbers, or hyphens, and start/end with a letter or number."
  }
}

variable "budget_alert_email" {
  description = "Email to which AWS budget alerts will be sent."
  type        = string
}

variable "monthly_budget_usd" {
  description = "Monthly budget in US dollars to trigger a budget notification."
  type        = number
  default     = 10.0
}
