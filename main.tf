# infrastructure/main.tf
# ──────────────────────────────────────────────────────────────────────────────
# Terraform config to provision all AWS resources for the log pipeline.
# Free-tier safe: uses smallest instance sizes.
#
# Usage:
#   terraform init
#   terraform plan
#   terraform apply
# ──────────────────────────────────────────────────────────────────────────────

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region"   { default = "ap-south-1" }
variable "project_name" { default = "log-pipeline" }
variable "s3_bucket"    { default = "sanket-data-lake-logs" }

# ── S3 Data Lake Bucket ───────────────────────────────────────────────────────
resource "aws_s3_bucket" "data_lake" {
  bucket = var.s3_bucket
  tags   = { Project = var.project_name, Env = "dev" }
}

resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration { status = "Enabled" }
}

# ── Kinesis Data Stream ───────────────────────────────────────────────────────
resource "aws_kinesis_stream" "log_stream" {
  name             = "${var.project_name}-stream"
  shard_count      = 1        # free tier: 1 shard = 1MB/s ingestion
  retention_period = 24       # hours

  tags = { Project = var.project_name }
}

# ── IAM Role for Lambda ───────────────────────────────────────────────────────
resource "aws_iam_role" "lambda_role" {
  name = "${var.project_name}-lambda-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "lambda_policy" {
  name = "${var.project_name}-lambda-policy"
  role = aws_iam_role.lambda_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["kinesis:GetRecords", "kinesis:GetShardIterator",
                    "kinesis:DescribeStream", "kinesis:ListStreams"]
        Resource = aws_kinesis_stream.log_stream.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:GetObject", "s3:ListBucket"]
        Resource = ["${aws_s3_bucket.data_lake.arn}",
                    "${aws_s3_bucket.data_lake.arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

# ── Lambda Function ───────────────────────────────────────────────────────────
resource "aws_lambda_function" "log_processor" {
  filename         = "lambda_processor.zip"    # zip your processor/ folder
  function_name    = "${var.project_name}-processor"
  role             = aws_iam_role.lambda_role.arn
  handler          = "lambda_processor.lambda_handler"
  runtime          = "python3.11"
  timeout          = 60
  memory_size      = 256

  environment {
    variables = {
      S3_BUCKET  = var.s3_bucket
      S3_PREFIX  = "logs/processed"
      AWS_REGION = var.aws_region
    }
  }

  tags = { Project = var.project_name }
}

# ── Kinesis → Lambda Trigger ──────────────────────────────────────────────────
resource "aws_lambda_event_source_mapping" "kinesis_trigger" {
  event_source_arn  = aws_kinesis_stream.log_stream.arn
  function_name     = aws_lambda_function.log_processor.arn
  starting_position = "LATEST"
  batch_size        = 100
  bisect_batch_on_function_error = true
}

# ── Glue Database & Crawler ───────────────────────────────────────────────────
resource "aws_glue_catalog_database" "logs_db" {
  name = "logs_analytics"
}

resource "aws_iam_role" "glue_role" {
  name = "${var.project_name}-glue-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_s3" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_glue_crawler" "logs_crawler" {
  database_name = aws_glue_catalog_database.logs_db.name
  name          = "${var.project_name}-crawler"
  role          = aws_iam_role.glue_role.arn

  s3_target {
    path = "s3://${var.s3_bucket}/logs/processed/"
  }

  schedule = "cron(0 * * * ? *)"   # hourly
  tags     = { Project = var.project_name }
}

# ── Outputs ───────────────────────────────────────────────────────────────────
output "kinesis_stream_name" { value = aws_kinesis_stream.log_stream.name }
output "s3_bucket_name"      { value = aws_s3_bucket.data_lake.bucket }
output "lambda_function_name"{ value = aws_lambda_function.log_processor.function_name }
output "glue_database"       { value = aws_glue_catalog_database.logs_db.name }
