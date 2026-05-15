#!/bin/bash
set -e

echo "Waiting for Kafka to be ready..."
until docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list &>/dev/null; do
  sleep 2
done
echo "Kafka is ready."

echo "Creating all SCRAM users via ZooKeeper..."

docker exec kafka kafka-configs.sh --zookeeper zookeeper:2181 --alter --add-config 'SCRAM-SHA-256=[password=admin-secret]' --entity-type users --entity-name admin 2>/dev/null || true

TENANTS=("tenant-acme" "tenant-globex" "tenant-initech")

for tenant in "${TENANTS[@]}"; do
  password="${tenant}-secret"
  docker exec kafka kafka-configs.sh --zookeeper zookeeper:2181 --alter --add-config "SCRAM-SHA-256=[password=$password]" --entity-type users --entity-name "$tenant" 2>/dev/null || true
done

echo "Creating client properties file for admin..."
docker exec -i kafka bash -c 'cat > /tmp/client.properties << EOF
sasl.mechanism=SCRAM-SHA-256
security.protocol=SASL_PLAINTEXT
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin-secret";
EOF'

echo "Waiting for admin credentials to propagate..."
for i in $(seq 1 15); do
  if docker exec kafka kafka-topics.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --list &>/dev/null; then
    echo "Admin user is active."
    break
  fi
  if [ "$i" -eq 15 ]; then
    echo "Warning: Admin credentials may not have propagated. Continuing anyway..."
  fi
  sleep 2
done

for tenant in "${TENANTS[@]}"; do
  password="${tenant}-secret"
  echo "Setting up $tenant..."

  docker exec kafka kafka-topics.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --create --topic "audit.${tenant}.events" --partitions 3 --replication-factor 1 2>/dev/null || echo "Topic audit.${tenant}.events may already exist"

  docker exec kafka kafka-acls.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --add --allow-principal "User:${tenant}" --operation WRITE --topic "audit.${tenant}.events" 2>/dev/null || true
  docker exec kafka kafka-acls.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --add --allow-principal "User:${tenant}" --operation READ --topic "audit.${tenant}.events" 2>/dev/null || true
  docker exec kafka kafka-acls.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --add --allow-principal "User:${tenant}" --operation READ --group "audit.${tenant}." --resource-pattern-type prefixed 2>/dev/null || true

  docker exec kafka kafka-configs.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --alter --add-config 'producer_byte_rate=1048576,consumer_byte_rate=1048576' --entity-type users --entity-name "$tenant" 2>/dev/null || true

  docker exec -i kafka bash -c "cat > /tmp/${tenant}.properties << EOF
sasl.mechanism=SCRAM-SHA-256
security.protocol=SASL_PLAINTEXT
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"${tenant}\" password=\"${password}\";
EOF"
done

echo "Creating audit.violations topic..."
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --create --topic audit.violations --partitions 3 --replication-factor 1 2>/dev/null || echo "Topic audit.violations may already exist"

echo "Setting ACLs for admin on audit.violations..."
docker exec kafka kafka-acls.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --add --allow-principal "User:admin" --operation WRITE --topic audit.violations 2>/dev/null || true
docker exec kafka kafka-acls.sh --bootstrap-server localhost:9093 --command-config /tmp/client.properties --add --allow-principal "User:admin" --operation READ --topic audit.violations 2>/dev/null || true

echo "Provisioning complete!"
