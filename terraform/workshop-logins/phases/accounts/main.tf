# One attendee's workshop login: an empty environment the attendee is EnvironmentAdmin on.
# `uv run deploy` signed in as that login finds this environment and deploys the lab into it.
# Applied once per attendee by `uv run workshop-logins` (through the Workshop Setup Accelerator).

terraform {
  required_version = ">= 1.0"
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "~> 2.73"
    }
  }
}

provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}

# The login must already be a user in the organization; `uv run workshop-logins` invites and accepts it first.
data "confluent_user" "attendee" {
  email = var.email
}

resource "confluent_environment" "attendee" {
  display_name = "streamhouse-${var.prefix}"

  # Same package core gives a new environment.
  stream_governance {
    package = "ADVANCED"
  }
}

resource "confluent_role_binding" "attendee" {
  principal   = "User:${data.confluent_user.attendee.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.attendee.resource_name
}
