locals {
  networks = {
    research = var.research_cidr
    live     = var.live_cidr
  }
}

resource "aws_vpc" "node" {
  for_each             = local.networks
  cidr_block           = each.value
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "${var.name_prefix}-${each.key}" }
}

resource "aws_subnet" "node" {
  for_each                = local.networks
  vpc_id                  = aws_vpc.node[each.key].id
  cidr_block              = each.value
  availability_zone       = var.zone
  map_public_ip_on_launch = false
}

resource "aws_internet_gateway" "node" {
  for_each = local.networks
  vpc_id   = aws_vpc.node[each.key].id
}

resource "aws_route_table" "node" {
  for_each = local.networks
  vpc_id   = aws_vpc.node[each.key].id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.node[each.key].id
  }
}

resource "aws_route_table_association" "node" {
  for_each       = local.networks
  subnet_id      = aws_subnet.node[each.key].id
  route_table_id = aws_route_table.node[each.key].id
}

resource "aws_security_group" "node" {
  for_each    = local.networks
  name        = "${var.name_prefix}-${each.key}"
  description = "QDP outbound-only host"
  vpc_id      = aws_vpc.node[each.key].id
  ingress     = []

  egress {
    description = "Outbound IPv4 connections"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_default_security_group" "node" {
  for_each = local.networks
  vpc_id   = aws_vpc.node[each.key].id
  ingress  = []
  egress   = []
}

resource "aws_eip" "live" {
  count      = var.live_eip_allocation_id == "" ? 1 : 0
  domain     = "vpc"
  depends_on = [aws_internet_gateway.node]
}

data "aws_eip" "live" {
  count = var.live_eip_allocation_id == "" ? 0 : 1
  id    = var.live_eip_allocation_id
}

resource "aws_eip_association" "live" {
  allocation_id = var.live_eip_allocation_id == "" ? aws_eip.live[0].id : var.live_eip_allocation_id
  instance_id   = aws_instance.live.id
}

output "live_egress_ip" {
  value = var.live_eip_allocation_id == "" ? aws_eip.live[0].public_ip : data.aws_eip.live[0].public_ip
}
