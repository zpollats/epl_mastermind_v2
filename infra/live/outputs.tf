output "data_bucket_name" {
  description = "Name of S3 data bucket."
  value       = aws_s3_bucket.data.id
}

output "data_bucket_arn" {
  description = "ARN of S3 data bucket."
  value       = aws_s3_bucket.data.arn 
}
