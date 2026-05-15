#!/bin/bash
set -e

# Users
kafka-configs --zookeeper zookeeper:2181 --alter --add-config "SCRAM-SHA-256=[password=admin-secret]" --entity-type users --entity-name admin
kafka-configs --zookeeper zookeeper:2181 --alter --add-config "SCRAM-SHA-256=[password=acme-secret]" --entity-type users --entity-name tenant-acme
kafka-configs --zookeeper zookeeper:2181 --alter --add-config "SCRAM-SHA-256=[password=globex-secret]" --entity-type users --entity-name tenant-globex
kafka-configs --zookeeper zookeeper:2181 --alter --add-config "SCRAM-SHA-256=[password=initech-secret]" --entity-type users --entity-name tenant-initech

# Wait for broker (using port 9093 with /client.properties)
echo "Waiting for broker to be ready..."
until kafka-topics --bootstrap-server kafka:9093 --command-config /client.properties --list > /dev/null 2>&1; do
  sleep 2
done

# Topics
echo "Creating topics..."
kafka-topics --bootstrap-server kafka:9093 --command-config /client.properties --create --if-not-exists --topic audit.tenant-acme.events --partitions 3 --replication-factor 1
kafka-topics --bootstrap-server kafka:9093 --command-config /client.properties --create --if-not-exists --topic audit.tenant-globex.events --partitions 3 --replication-factor 1
kafka-topics --bootstrap-server kafka:9093 --command-config /client.properties --create --if-not-exists --topic audit.tenant-initech.events --partitions 3 --replication-factor 1
kafka-topics --bootstrap-server kafka:9093 --command-config /client.properties --create --if-not-exists --topic audit.violations --partitions 3 --replication-factor 1

# ACLs
echo "Configuring ACLs..."
# Admin (Full access)
kafka-acls --bootstrap-server kafka:9093 --command-config /client.properties --add --allow-principal "User:admin" --operation All --topic "*" --cluster --group "*"

# Tenants
# ACME
kafka-acls --bootstrap-server kafka:9093 --command-config /client.properties --add --allow-principal User:tenant-acme --operation Read --operation Write --topic audit.tenant-acme.events
kafka-acls --bootstrap-server kafka:9093 --command-config /client.properties --add --allow-principal User:tenant-acme --operation Read --group audit.tenant-acme.archive.group

# GLOBEX
kafka-acls --bootstrap-server kafka:9093 --command-config /client.properties --add --allow-principal User:tenant-globex --operation Read --operation Write --topic audit.tenant-globex.events
kafka-acls --bootstrap-server kafka:9093 --command-config /client.properties --add --allow-principal User:tenant-globex --operation Read --group audit.tenant-globex.archive.group

# INITECH
kafka-acls --bootstrap-server kafka:9093 --command-config /client.properties --add --allow-principal User:tenant-initech --operation Read --operation Write --topic audit.tenant-initech.events
kafka-acls --bootstrap-server kafka:9093 --command-config /client.properties --add --allow-principal User:tenant-initech --operation Read --group audit.tenant-initech.archive.group

# Quotas
echo "Configuring Quotas..."
kafka-configs --bootstrap-server kafka:9093 --command-config /client.properties --alter --add-config "producer_byte_rate=1048576,consumer_byte_rate=2097152" --entity-type users --entity-name tenant-acme
kafka-configs --bootstrap-server kafka:9093 --command-config /client.properties --alter --add-config "producer_byte_rate=524288,consumer_byte_rate=1048576" --entity-type users --entity-name tenant-globex
kafka-configs --bootstrap-server kafka:9093 --command-config /client.properties --alter --add-config "producer_byte_rate=2097152,consumer_byte_rate=4194304" --entity-type users --entity-name tenant-initech

echo "Provisioning complete!"
