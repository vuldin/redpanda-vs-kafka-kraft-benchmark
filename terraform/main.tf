terraform {
  required_version = ">= 1.3"
  required_providers {
    aws    = { source = "hashicorp/aws", version = ">= 4.0" }
    random = { source = "hashicorp/random", version = "~> 3.4" }
    local  = { source = "hashicorp/local", version = "~> 2.4" }
    http   = { source = "hashicorp/http", version = "~> 3.4" }
  }
}

provider "aws" {
  region = var.region
}

resource "random_id" "hash" {
  byte_length = 4
}

# --- Networking, shared by both backends ------------------------------------

resource "aws_vpc" "bench" {
  cidr_block = "10.0.0.0/16"
  tags       = { Name = "rp-vs-kafka-${random_id.hash.hex}", owner = var.owner }
}

resource "aws_internet_gateway" "igw" {
  vpc_id = aws_vpc.bench.id
  tags   = { owner = var.owner }
}

resource "aws_route" "internet" {
  route_table_id         = aws_vpc.bench.main_route_table_id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.igw.id
}

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  # var.azs empty (default) -> auto-select 3 available AZs in var.region, so
  # this module works in any region without also having to override azs by
  # hand to match.
  azs = length(var.azs) > 0 ? var.azs : slice(data.aws_availability_zones.available.names, 0, 3)
}

# One subnet per AZ so both backends' brokers/clients spread across AZs.
resource "aws_subnet" "bench" {
  for_each                = { for idx, az in local.azs : az => idx }
  vpc_id                  = aws_vpc.bench.id
  cidr_block              = "10.0.${each.value}.0/24"
  map_public_ip_on_launch = true
  availability_zone       = each.key
  tags                    = { owner = var.owner }
}

locals {
  subnet_ids = [for az in local.azs : aws_subnet.bench[az].id]
}

data "http" "myip" {
  url = "https://ipv4.icanhazip.com"
}

resource "aws_security_group" "bench" {
  name   = "rp-vs-kafka-${random_id.hash.hex}"
  vpc_id = aws_vpc.bench.id

  # Full connectivity inside the VPC (both backends' brokers <-> clients)
  ingress {
    from_port   = 0
    to_port     = 65535
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/16"]
  }

  # SSH + admin/metrics from the machine running this harness only
  ingress {
    from_port   = 0
    to_port     = 65535
    protocol    = "tcp"
    cidr_blocks = ["${chomp(data.http.myip.response_body)}/32"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "rp-vs-kafka-${random_id.hash.hex}", owner = var.owner }
}

resource "aws_key_pair" "auth" {
  key_name   = "${var.key_name}-${random_id.hash.hex}"
  public_key = file(var.public_key_path)
}

data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd/ubuntu-jammy-22.04-amd64-server-*"]
  }
  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

# --- Instances ----------------------------------------------------------------
# Both broker groups are provisioned at once (not reprovisioned between
# backends): there are only two backends, OMB runs against each happen
# back-to-back rather than concurrently, and keeping both up avoids two full
# apply/destroy cycles per comparison run.

resource "aws_instance" "redpanda_broker" {
  count                  = var.deploy_redpanda ? var.redpanda_broker_count : 0
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.broker_instance_type
  key_name               = aws_key_pair.auth.id
  subnet_id              = local.subnet_ids[count.index % length(local.subnet_ids)]
  vpc_security_group_ids = [aws_security_group.bench.id]
  monitoring             = true
  root_block_device { volume_size = 50 }
  tags = { Name = "redpanda-broker-${count.index}", owner = var.owner, backend = "redpanda" }
}

resource "aws_instance" "kafka_broker" {
  count                  = var.deploy_kafka ? var.kafka_broker_count : 0
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.kafka_broker_instance_type != "" ? var.kafka_broker_instance_type : var.broker_instance_type
  key_name               = aws_key_pair.auth.id
  subnet_id              = local.subnet_ids[count.index % length(local.subnet_ids)]
  vpc_security_group_ids = [aws_security_group.bench.id]
  monitoring             = true
  root_block_device { volume_size = 50 }
  tags = { Name = "kafka-broker-${count.index}", owner = var.owner, backend = "kafka-kraft" }
}

resource "aws_instance" "client" {
  count                  = var.client_count
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.client_instance_type
  key_name               = aws_key_pair.auth.id
  subnet_id              = local.subnet_ids[count.index % length(local.subnet_ids)]
  vpc_security_group_ids = [aws_security_group.bench.id]
  monitoring             = true
  root_block_device { volume_size = 50 }
  tags = { Name = "bench-client-${count.index}", owner = var.owner }
}

resource "local_file" "inventory" {
  filename = "${path.module}/hosts.ini"
  content = templatefile("${path.module}/hosts.ini.tpl", {
    redpanda_broker_public_ips  = aws_instance.redpanda_broker[*].public_ip
    redpanda_broker_private_ips = aws_instance.redpanda_broker[*].private_ip
    kafka_broker_public_ips     = aws_instance.kafka_broker[*].public_ip
    kafka_broker_private_ips    = aws_instance.kafka_broker[*].private_ip
    client_public_ips           = aws_instance.client[*].public_ip
    client_private_ips          = aws_instance.client[*].private_ip
    ssh_user                    = var.ssh_user
  })
}
