# Multi-Tenant SaaS Audit Log System

A production-grade, multi-tenant audit logging system built with Apache Kafka, Docker, and Spring Boot. This system enforces strict tenant isolation using Kafka ACLs and resource limits via Client Quotas.

## Architecture

- **HTTP Gateway**: A Spring Boot application that receives audit events and routes them to tenant-specific Kafka topics.
- **Apache Kafka**: The backbone of the system, configured with SASL/SCRAM authentication and ACLs.
- **ZooKeeper**: Manages Kafka cluster state and stores SCRAM credentials.
- **MinIO**: S3-compatible storage used for long-term archival of audit logs.
- **Archival Worker**: A background service within the app that periodically moves old logs from Kafka to MinIO.

## Security Model

1. **Isolation**: Each tenant has a dedicated topic namespace (`audit.{tenant_id}.events`).
2. **Authentication**: SASL/SCRAM is used for all clients.
3. **Authorization**: Kafka ACLs restrict tenants to their own topics and consumer groups.
4. **Fair Use**: Client quotas limit each tenant to 1MB/s throughput (producer and consumer).

## Getting Started

### Prerequisites
- Docker and Docker Compose

### Setup

1. **Start the Infrastructure**:
   ```bash
   docker-compose up --build -d
   ```
   Wait for all services to reach a healthy state (check with `docker-compose ps`).

2. **Provision Tenants**:
   Run the provisioning script to create topics, users, ACLs, and quotas:
   ```bash
   ./provision.sh
   ```

## Verification

### 1. ACL Enforcement
Test that a tenant cannot access another tenant's data:
```bash
./test_acl_violation.sh
```
The script should exit with a non-zero status and show an `AuthorizationException`.

### 2. Quota Enforcement
Test that a tenant is throttled when exceeding the 1MB/s limit:
```bash
./test_quota_violation.sh
```
Check Kafka broker logs for `produce-throttle-time-avg` to verify throttling.

### 3. API Gateway
Send a valid event:
```bash
curl -X POST http://localhost:8080/events \
  -H "X-Tenant-ID: tenant-acme" \
  -H "Content-Type: application/json" \
  -d '{
    "actor_id": "user-123",
    "action": "LOGIN",
    "timestamp": "2024-05-15T12:00:00Z",
    "details": {"ip": "1.2.3.4"}
  }'
```

### 4. Archival
Events older than 5 minutes are archived to MinIO. You can verify this by checking the `kafka-archive` bucket in the MinIO Console at `http://localhost:9001` (login: `minioadmin` / `minioadmin`).

## Project Structure
- `app/`: Spring Boot Gateway and Archival Service source code.
- `kafka/`: Kafka configuration files (JAAS).
- `provision.sh`: Bootstrapping script.
- `test_acl_violation.sh`: ACL validation script.
- `test_quota_violation.sh`: Quota validation script.
- `SECURITY.md`: Security analysis report.
- `.env.example`: Environment variable template.
