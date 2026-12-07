# One EC2 instance running the docker-compose stack, with a separate EBS volume for the journal, snapshots and
# MySQL data (survives instance replacement). You run this with your own AWS account:
#   cd deploy/aws && terraform init && terraform apply -var 'my_ip=203.0.113.7/32' -var 'key_name=my-key'
#   terraform destroy   # when done: an always-on c6i.xlarge costs roughly USD 4-5 per day
terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  type    = string
  default = "ap-south-1" # Mumbai
}
variable "instance_type" {
  type        = string
  default     = "c6i.xlarge" # 4 vCPU, compute-optimised, fixed performance (no burst credits)
  description = "Avoid t3/t4g burstable types for latency tests: CPU credits throttle you mid-benchmark."
}
variable "my_ip" {
  type        = string
  description = "Your public IP in CIDR form (e.g. 203.0.113.7/32). Only this address can reach the instance."
}
variable "key_name" {
  type        = string
  description = "Name of an existing EC2 key pair, for SSH."
}
variable "repo_url" {
  type    = string
  default = "https://github.com/Naveen-123-github/order-book-and-matching-engine.git"
}
variable "repo_ref" {
  type    = string
  default = "main"
}
variable "data_volume_gb" {
  type    = number
  default = 50
}

data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"] # Canonical
  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }
}

resource "aws_security_group" "exchange" {
  name        = "exchange"
  description = "Exchange demo: SSH, dashboard, Grafana and the TCP gateway, from one IP only"
  dynamic "ingress" {
    for_each = { ssh = 22, http = 8080, gateway = 9001, grafana = 3000 }
    content {
      description = ingress.key
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = [var.my_ip]
    }
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "exchange" {
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.instance_type
  key_name               = var.key_name
  vpc_security_group_ids = [aws_security_group.exchange.id]
  user_data = templatefile("${path.module}/cloud-init.yaml", {
    repo_url = var.repo_url
    repo_ref = var.repo_ref
  })
  root_block_device {
    volume_type = "gp3"
    volume_size = 30
  }
  metadata_options {
    http_tokens = "required" # IMDSv2 only
  }
  tags = { Name = "exchange" }
}

# gp3: 3,000 IOPS / 125 MB/s baseline regardless of size. fsync latency on EBS is a network round trip
# (expect hundreds of microseconds to a few ms) - compare with the local-disk numbers in docs/phase-3.
resource "aws_ebs_volume" "data" {
  availability_zone = aws_instance.exchange.availability_zone
  size              = var.data_volume_gb
  type              = "gp3"
  iops              = 3000
  throughput        = 125
  tags              = { Name = "exchange-data" }
}

resource "aws_volume_attachment" "data" {
  device_name = "/dev/sdf"
  volume_id   = aws_ebs_volume.data.id
  instance_id = aws_instance.exchange.id
}

output "dashboard" {
  value = "http://${aws_instance.exchange.public_ip}:8080"
}
output "grafana" {
  value = "http://${aws_instance.exchange.public_ip}:3000"
}
output "gateway" {
  value = "${aws_instance.exchange.public_ip}:9001"
}
output "ssh" {
  value = "ssh ubuntu@${aws_instance.exchange.public_ip}"
}
