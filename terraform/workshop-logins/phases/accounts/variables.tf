variable "confluent_cloud_api_key" {
  description = "OrganizationAdmin Cloud API key"
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "OrganizationAdmin Cloud API secret"
  type        = string
  sensitive   = true
}

variable "email" {
  description = "The attendee's login"
  type        = string
}

variable "prefix" {
  description = "Per-attendee suffix for the environment name, e.g. wp001"
  type        = string
}
