[redpanda_broker]
%{ for i, ip in redpanda_broker_public_ips ~}
${ip} ansible_user=${ssh_user} ansible_become=True private_ip=${redpanda_broker_private_ips[i]} id=${i}
%{ endfor ~}

[kafka_broker]
%{ for i, ip in kafka_broker_public_ips ~}
${ip} ansible_user=${ssh_user} ansible_become=True private_ip=${kafka_broker_private_ips[i]} id=${i}
%{ endfor ~}

[client]
%{ for i, ip in client_public_ips ~}
${ip} ansible_user=${ssh_user} ansible_become=True private_ip=${client_private_ips[i]} id=${i}
%{ endfor ~}

[all:vars]
redpanda_seed_private_ip=${length(redpanda_broker_private_ips) > 0 ? redpanda_broker_private_ips[0] : ""}
kafka_seed_private_ip=${length(kafka_broker_private_ips) > 0 ? kafka_broker_private_ips[0] : ""}
