locals {
  buckets = toset(["lake", "inbox", "receipts"])
}

resource "aws_s3_bucket" "qdp" {
  for_each = local.buckets
  bucket   = "${var.name_prefix}-${each.key}"
}

resource "aws_s3_bucket_public_access_block" "qdp" {
  for_each                = aws_s3_bucket.qdp
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "qdp" {
  for_each = aws_s3_bucket.qdp
  bucket   = each.value.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "qdp" {
  for_each   = aws_s3_bucket.qdp
  bucket     = each.value.id
  depends_on = [aws_s3_bucket_versioning.qdp]

  rule {
    id     = "version-and-upload-retention"
    status = "Enabled"
    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 30
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

output "buckets" {
  value = { for key, bucket in aws_s3_bucket.qdp : key => bucket.bucket }
}
