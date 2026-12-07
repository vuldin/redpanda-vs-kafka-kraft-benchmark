output "redpanda_broker_public_ips" {
  value = aws_instance.redpanda_broker[*].public_ip
}

output "redpanda_broker_private_ips" {
  value = aws_instance.redpanda_broker[*].private_ip
}

output "kafka_broker_public_ips" {
  value = aws_instance.kafka_broker[*].public_ip
}

output "kafka_broker_private_ips" {
  value = aws_instance.kafka_broker[*].private_ip
}

output "client_public_ips" {
  value = aws_instance.client[*].public_ip
}

output "client_private_ips" {
  value = aws_instance.client[*].private_ip
}

# First client doubles as the benchmark coordinator.
output "coordinator_public_ip" {
  value = aws_instance.client[0].public_ip
}

output "broker_instance_type" {
  value = var.broker_instance_type
}

output "kafka_broker_instance_type_effective" {
  value = var.kafka_broker_instance_type != "" ? var.kafka_broker_instance_type : var.broker_instance_type
}
