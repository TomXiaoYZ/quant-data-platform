variable "region" {
  type = string
  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.region))
    error_message = "Provide a valid AWS region."
  }
}

variable "zone" {
  type = string
  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+[a-z]$", var.zone))
    error_message = "Provide a valid AWS availability zone."
  }
}

variable "name_prefix" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.name_prefix))
    error_message = "Provide a globally unique prefix of 6–30 lowercase letters, digits or hyphens."
  }
}

variable "research_cidr" {
  type = string
  validation {
    condition     = can(cidrnetmask(var.research_cidr)) && can(regex("/(1[6-9]|2[0-8])$", var.research_cidr))
    error_message = "Provide an IPv4 subnet CIDR with a /16–/28 prefix."
  }
}

variable "live_cidr" {
  type = string
  validation {
    condition     = can(cidrnetmask(var.live_cidr)) && can(regex("/(1[6-9]|2[0-8])$", var.live_cidr))
    error_message = "Provide an IPv4 subnet CIDR with a /16–/28 prefix."
  }
}

variable "live_eip_allocation_id" {
  description = "Existing regional VPC Elastic IP allocation ID. Empty allocates one."
  type        = string
  default     = ""
  validation {
    condition     = var.live_eip_allocation_id == "" || can(regex("^eipalloc-[a-f0-9]+$", var.live_eip_allocation_id))
    error_message = "Provide a valid Elastic IP allocation ID, or leave empty."
  }
}

variable "live_ami_id" {
  description = "ARM64 AMI with the live entry point when available. Empty uses Amazon Linux 2023."
  type        = string
  default     = ""
  validation {
    condition     = var.live_ami_id == "" || can(regex("^ami-[a-f0-9]+$", var.live_ami_id))
    error_message = "Provide a valid ARM64 AMI ID, or leave empty."
  }
}
