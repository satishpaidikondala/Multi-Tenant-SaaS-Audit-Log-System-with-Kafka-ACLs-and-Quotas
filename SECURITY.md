# Security Analysis

#### Credential Rotation Strategy
Credentials for tenant SCRAM users (tenant-acme, tenant-globex, tenant-initech) and the admin super user are provisioned via the provision.sh script using kafka-configs.sh. To rotate credentials, the script can be re-run with new passwords using the --alter --add-config flag on the --entity-type users --entity-name entity. The gateway service retrieves passwords from environment variables defined in docker-compose.yml. A rotation procedure would involve:
1. Updating the password environment variable in docker-compose.yml and .env.
2. Re-running provision.sh with the new password to update Kafka's SCRAM credential store.
3. Restarting the app service so it picks up the new credential from the environment.
Automated rotation can be implemented with a scheduled job that follows the same steps and staggers updates across tenants to avoid service disruption.

#### Credential Leak Impact and Mitigation
If a tenant's SCRAM credentials are leaked (e.g., tenant-acme), the blast radius is limited by Kafka ACLs. The compromised principal (User:tenant-acme) is restricted to WRITE and READ operations on only its own topic (audit.tenant-acme.events) and its consumer group. It cannot access other tenants' topics, create/delete topics, or alter cluster configuration. Mitigation steps include:
1. Immediately rotating the compromised tenant's password via kafka-configs.sh --alter.
2. Auditing the tenant's topic for any anomalous messages.
3. If the admin super user credentials are leaked, all credentials must be rotated and the cluster should be considered compromised since the admin can manage ACLs, topics, and quotas.
Network-level isolation (internal Docker network) and SASL/SCRAM authentication provide additional layers of defense.

#### Gaps for Enterprise Multi-Tenancy
1. No TLS encryption: All communication uses SASL_PLAINTEXT (authentication only, no encryption). Enterprise deployments require SASL_SSL to encrypt data in transit.
2. No tenant-specific audit trail of admin operations: The admin super user has unrestricted access; there is no separate audit log tracking which admin performed what operation on the cluster.
3. No resource isolation beyond client quotas: Topics share the same broker disk and network bandwidth. Enterprise deployments should consider tiered storage, partition quota enforcement, and separate Kafka clusters for different sensitivity levels.
4. No centralized identity provider integration: SCRAM credentials are managed locally. Enterprise systems should integrate with LDAP/OIDC for single sign-on and centralized user lifecycle management.
5. No data encryption at rest: Messages stored in Kafka topics and MinIO archives are unencrypted. Enterprise deployments should enable Kafka disk encryption and MinIO server-side encryption with KMS.
6. No schema registry or message validation: The gateway accepts arbitrary JSON without schema validation. Enterprise systems should integrate with Confluent Schema Registry to enforce message contracts per tenant.
