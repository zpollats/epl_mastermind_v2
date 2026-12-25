resource "aws_s3_bucket" "data" {
  bucket = "TODO"
}

# TODO: versioning (raw/ is your source of truth. Protect it from bad overwrites)
# TODO: SSE-S3 encryption, public access block (same as bootstrap)
# TODO: aws_s3_bucket_lifecycle_configuration:
#   - expire noncurrent versions after N days   (versioning without this keeps every old version, and its cost, forever)
#   - abort incomplete multipart uploads after 7 days
# Note: don't create raw/ or processed/ "folders". S3 has no folders; a prefix appears when the first object is written