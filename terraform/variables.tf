variable "region" {
  type        = string
  default     = "us-west-2"
  description = "AWS region. us-west-2 is the one this repo has actually been run and verified end-to-end in -- other regions should work (nothing else here is region-specific) but haven't been exercised."
}

variable "az" {
  type        = string
  default     = ""
  description = "AZ to deploy both backends' brokers and the clients into. Empty (default) auto-selects one available AZ in var.region. Everything shares one AZ because a cluster placement group requires it -- set this explicitly only to pin a specific AZ."
}

variable "public_key_path" {
  type        = string
  description = "Path to the SSH public key Terraform imports as the EC2 key pair."
}

variable "key_name" {
  type    = string
  default = "rp-vs-kafka-bench"
}

variable "ssh_user" {
  type    = string
  default = "ubuntu"
}

variable "owner" {
  type        = string
  default     = "redpanda-vs-kafka-kraft-benchmark"
  description = "Value for the owner tag on all resources."
}

variable "broker_instance_type" {
  type        = string
  default     = "i4i.xlarge"
  description = "EC2 instance type for both Redpanda and Kafka brokers by default (must have local NVMe). Held equal across backends for a fair comparison unless kafka_broker_instance_type overrides it."
}

variable "kafka_broker_instance_type" {
  type        = string
  default     = ""
  description = "EC2 instance type for Kafka brokers specifically. Empty string (default) means \"inherit broker_instance_type\" -- set this only to deliberately test asymmetric sizing."
}

variable "redpanda_broker_count" {
  type        = number
  default     = 3
  description = "Number of Redpanda brokers. redpanda_broker[0] is the Raft seed the others join."
}

variable "kafka_broker_count" {
  type        = number
  default     = 3
  description = "Number of Kafka brokers. Every node runs combined KRaft broker+controller roles (see docs/01-provision-clusters.md for the dedicated-controller variant, not wired into v1)."
}

variable "deploy_redpanda" {
  type        = bool
  default     = true
  description = "Whether to provision the Redpanda broker group."
}

variable "deploy_kafka" {
  type        = bool
  default     = true
  description = "Whether to provision the Kafka (KRaft) broker group."
}

variable "client_instance_type" {
  type        = string
  default     = "c5n.xlarge"
  description = "EC2 instance type for the OMB load client(s)."
}

variable "client_count" {
  type        = number
  default     = 2
  description = "Number of OMB load clients. client[0] also runs the benchmark coordinator. OMB has no single-remote-worker mode, so this must be >= 2 to exercise distributed --workers mode."
}
