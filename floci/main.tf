terraform {
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

# Bez endpointu i kluczy w kodzie: AWS_ENDPOINT_URL kieruje wszystkie wywołania do floci.
provider "aws" {
  region = "eu-central-1"
}

resource "aws_s3_bucket" "floci" {
  bucket = "tbd-2026z-z5-floci"
}

output "bucket" {
  value = aws_s3_bucket.floci.bucket
}
