#!/bin/bash
set +e
echo "Testing ACL violation: tenant-globex attempting to produce to audit.tenant-acme.events..."

timeout 10 docker exec -i kafka kafka-console-producer.sh \
  --bootstrap-server localhost:9093 \
  --producer.config /tmp/tenant-globex.properties \
  --topic audit.tenant-acme.events 2>/tmp/acme_err.txt <<< "cross-tenant-test-message"

cat /tmp/acme_err.txt >&2

if grep -qiE "TopicAuthorizationException|AuthorizationException|Not authorized to access topics" /tmp/acme_err.txt; then
  echo "PASS: ACL correctly blocked cross-tenant access"
  exit 1
else
  echo "FAIL: ACL did not block cross-tenant access (or unexpected error)"
  exit 0
fi
