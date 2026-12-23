data "aws_availability_zones" "available" {
  count = length(var.availability_zones) == 0 ? 1 : 0
  state = "available"
}

locals {
  zones = length(var.availability_zones) > 0 ? var.availability_zones : slice(data.aws_availability_zones.available[0].names, 0, 2)
}

resource "aws_vpc" "this" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true # MSK and the interface endpoints are reached by private DNS names
  tags                 = merge(local.tags, { Name = local.name })
}

# Private only: no internet gateway, no NAT. AWS services are reached through endpoints.
resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.this.id
  cidr_block        = cidrsubnet(var.vpc_cidr, 8, count.index)
  availability_zone = local.zones[count.index]
  tags              = merge(local.tags, { Name = "${local.name}-private-${count.index}" })
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.this.id
  tags   = merge(local.tags, { Name = "${local.name}-private" })
}

resource "aws_route_table_association" "private" {
  count          = 2
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

resource "aws_security_group" "clients" {
  name        = "${local.name}-clients"
  description = "Kafka clients: producer and EMR Serverless"
  vpc_id      = aws_vpc.this.id
  tags        = local.tags
}

resource "aws_security_group" "services" {
  name        = "${local.name}-services"
  description = "MSK brokers and interface endpoints"
  vpc_id      = aws_vpc.this.id
  tags        = local.tags
}

resource "aws_vpc_security_group_ingress_rule" "services" {
  for_each                     = { kafka_iam = 9098, https = 443 }
  security_group_id            = aws_security_group.services.id
  referenced_security_group_id = aws_security_group.clients.id
  ip_protocol                  = "tcp"
  from_port                    = each.value
  to_port                      = each.value
  description                  = each.key
}

resource "aws_vpc_security_group_egress_rule" "to_services" {
  for_each                     = { kafka_iam = 9098, https = 443 }
  security_group_id            = aws_security_group.clients.id
  referenced_security_group_id = aws_security_group.services.id
  ip_protocol                  = "tcp"
  from_port                    = each.value
  to_port                      = each.value
  description                  = each.key
}

# S3 traffic leaves through the gateway endpoint, whose addresses are public ranges.
resource "aws_vpc_security_group_egress_rule" "to_s3" {
  security_group_id = aws_security_group.clients.id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "S3 gateway endpoint"
}

# Spark executors talk to the driver on random ports.
resource "aws_vpc_security_group_ingress_rule" "between_workers" {
  security_group_id            = aws_security_group.clients.id
  referenced_security_group_id = aws_security_group.clients.id
  ip_protocol                  = "tcp"
  from_port                    = 1024
  to_port                      = 65535
  description                  = "Spark driver and executors"
}

resource "aws_vpc_security_group_egress_rule" "between_workers" {
  security_group_id            = aws_security_group.clients.id
  referenced_security_group_id = aws_security_group.clients.id
  ip_protocol                  = "tcp"
  from_port                    = 1024
  to_port                      = 65535
  description                  = "Spark driver and executors"
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.this.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway" # free, unlike the interface type
  route_table_ids   = [aws_route_table.private.id]
  tags              = merge(local.tags, { Name = "${local.name}-s3" })
}

resource "aws_vpc_endpoint" "interface" {
  for_each            = toset(["glue", "logs", "sts"])
  vpc_id              = aws_vpc.this.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  private_dns_enabled = true
  subnet_ids          = aws_subnet.private[*].id
  security_group_ids  = [aws_security_group.services.id]
  tags                = merge(local.tags, { Name = "${local.name}-${each.key}" })
}
