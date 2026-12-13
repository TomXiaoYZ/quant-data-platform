variable "project_id" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "Provide a valid GCP project ID."
  }
}

variable "region" {
  type = string
  validation {
    condition     = can(regex("^[a-z]+(-[a-z]+)+[0-9]+$", var.region))
    error_message = "Provide a valid GCP region."
  }
}

variable "zone" {
  type = string
  validation {
    condition     = can(regex("^[a-z]+(-[a-z]+)+[0-9]+-[a-z]$", var.zone))
    error_message = "Provide a valid GCP zone."
  }
}

variable "name_prefix" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.name_prefix))
    error_message = "Provide a globally unique prefix of 6–30 lowercase letters, digits or hyphens."
  }
}

variable "research_operator" {
  description = "IAP and OS Login IAM principal for the research VM."
  type        = string
  validation {
    condition     = can(regex("^(user|group):[^[:space:]@]+@[^[:space:]@]+$", var.research_operator))
    error_message = "Provide a user: or group: email principal."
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

variable "live_address_name" {
  description = "Existing regional reserved IPv4 address name. Empty allocates one."
  type        = string
  default     = ""
  validation {
    condition     = var.live_address_name == "" || can(regex("^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$", var.live_address_name))
    error_message = "Provide a valid regional Compute Engine address name, or leave empty."
  }
}

variable "live_boot_image" {
  description = "Compute Engine image for the live host, including its execution entry point when available."
  type        = string
  default     = "debian-cloud/debian-12"
  validation {
    condition     = trimspace(var.live_boot_image) != ""
    error_message = "Provide a non-empty boot image reference."
  }
}
