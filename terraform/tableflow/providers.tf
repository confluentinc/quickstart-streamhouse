terraform {
  required_version = ">= 1.0"
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "~> 2.73"
    }
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.17.0"
    }
    time = {
      source  = "hashicorp/time"
      version = ">= 0.9.0" # time_sleep.tableflow_role
    }
  }
}

# Confluent provider is configured with the Cloud API key/secret from core state,
# so this root never needs its own credentials in tfvars.
provider "confluent" {
  cloud_api_key    = data.terraform_remote_state.core.outputs.confluent_cloud_api_key
  cloud_api_secret = data.terraform_remote_state.core.outputs.confluent_cloud_api_secret
}

# The AWS provider uses the AWS CLI's identity (aws login, aws sso login, a profile, or environment variables).
# Deploy never copies AWS credentials, so they refresh as the provider needs them.
#
# With the S3/Glue path off (enable_analytics = false), every AWS resource in analytics.tf is count = 0. The
# placeholder keys and skip_* flags stop the provider from ever calling AWS, so plan and destroy work without an
# AWS identity.
provider "aws" {
  region     = data.terraform_remote_state.core.outputs.cloud_region
  access_key = local.analytics_enabled ? null : "unused-analytics-disabled"
  secret_key = local.analytics_enabled ? null : "unused-analytics-disabled"

  skip_credentials_validation = !local.analytics_enabled
  skip_requesting_account_id  = !local.analytics_enabled
  skip_region_validation      = !local.analytics_enabled
}
