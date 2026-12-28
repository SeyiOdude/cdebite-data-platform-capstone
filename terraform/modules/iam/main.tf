resource "aws_iam_role" "redshift_copy" {
  name = "${var.name_prefix}-redshift-copy-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Principal = {
          Service = [
            "redshift.amazonaws.com",
            "redshift-serverless.amazonaws.com"
          ]
        }

        Action = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "redshift_copy" {
  name = "${var.name_prefix}-redshift-copy-policy"
  role = aws_iam_role.redshift_copy.name

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ListDataLakeBucket"
        Effect = "Allow"

        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]

        Resource = var.data_lake_bucket_arn
      },
      {
        Sid    = "ReadLandingFiles"
        Effect = "Allow"

        Action = [
          "s3:GetObject"
        ]

        Resource = [
          "${var.data_lake_bucket_arn}/raw/*",
          "${var.data_lake_bucket_arn}/manifests/*"
        ]
      }
    ]
  })
}

resource "aws_iam_user" "airbyte" {
  name          = "${var.name_prefix}-airbyte"
  force_destroy = false
}

resource "aws_iam_user_policy" "airbyte_s3" {
  name = "${var.name_prefix}-airbyte-s3-policy"
  user = aws_iam_user.airbyte.name

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "BucketAccess"
        Effect = "Allow"

        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation",
          "s3:ListBucketMultipartUploads"
        ]

        Resource = var.data_lake_bucket_arn
      },
      {
        Sid    = "ObjectAccess"
        Effect = "Allow"

        Action = [
          "s3:PutObject",
          "s3:GetObject",
          "s3:DeleteObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts"
        ]

        Resource = [
          "${var.data_lake_bucket_arn}/raw/supabase/*",
          "${var.data_lake_bucket_arn}/raw/google_sheets/*"
        ]
      }
    ]
  })
}
