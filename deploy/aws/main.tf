data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

resource "aws_instance" "research" {
  ami                         = data.aws_ssm_parameter.al2023.value
  instance_type               = "t4g.medium"
  subnet_id                   = aws_subnet.node["research"].id
  associate_public_ip_address = true
  vpc_security_group_ids      = [aws_security_group.node["research"].id]
  iam_instance_profile        = aws_iam_instance_profile.node["research"].name

  metadata_options {
    http_tokens = "required"
  }

  root_block_device {
    encrypted = true
  }

  tags = { Name = "${var.name_prefix}-research" }
}

resource "aws_instance" "live" {
  # Inject the separately built qdp-exec entry point through the operator's AMI.
  ami                         = var.live_ami_id == "" ? data.aws_ssm_parameter.al2023.value : var.live_ami_id
  instance_type               = "t4g.small"
  subnet_id                   = aws_subnet.node["live"].id
  associate_public_ip_address = false
  vpc_security_group_ids      = [aws_security_group.node["live"].id]
  iam_instance_profile        = aws_iam_instance_profile.node["live"].name

  metadata_options {
    http_tokens = "required"
  }

  root_block_device {
    encrypted = true
  }

  tags = { Name = "${var.name_prefix}-live" }
}

data "aws_partition" "current" {}

resource "aws_iam_role" "node" {
  for_each = local.networks
  name     = "${var.name_prefix}-${each.key}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_instance_profile" "node" {
  for_each = local.networks
  name     = "${var.name_prefix}-${each.key}"
  role     = aws_iam_role.node[each.key].name
}

resource "aws_iam_role_policy_attachment" "research_ssm" {
  role       = aws_iam_role.node["research"].name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

locals {
  storage_read = {
    research = ["lake", "receipts"]
    live     = ["inbox"]
  }
  storage_write = {
    research = ["lake", "inbox"]
    live     = ["receipts"]
  }
}

resource "aws_iam_role_policy" "storage" {
  for_each = local.networks
  name     = "qdp-object-storage"
  role     = aws_iam_role.node[each.key].name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = [for key in local.storage_read[each.key] : aws_s3_bucket.qdp[key].arn]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = [for key in local.storage_read[each.key] : "${aws_s3_bucket.qdp[key].arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = [for key in local.storage_write[each.key] : "${aws_s3_bucket.qdp[key].arn}/*"]
      }
      ], each.key == "research" ? [{
        Effect   = "Allow"
        Action   = ["s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = ["${aws_s3_bucket.qdp["lake"].arn}/*"]
    }] : [])
  })
}

# Add the payload as a separate operator action. Terraform owns metadata only.
resource "aws_secretsmanager_secret" "live" {
  name = "${var.name_prefix}-live-venue"
}

resource "aws_iam_role_policy" "live_secret" {
  name = "qdp-live-secret"
  role = aws_iam_role.node["live"].name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue"]
      Resource = aws_secretsmanager_secret.live.arn
    }]
  })
}

output "live_secret_id" {
  value = aws_secretsmanager_secret.live.arn
}
