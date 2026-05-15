#!/bin/bash
echo "Testing quota violation: tenant-initech producing at high rate..."

echo "Starting high-rate production to exceed 1MB/s quota..."
echo "Sending 100KB records at max throughput for 20 seconds..."

docker exec kafka kafka-producer-perf-test.sh \
  --topic audit.tenant-initech.events \
  --num-records 200 \
  --record-size 102400 \
  --throughput -1 \
  --producer.config /tmp/tenant-initech.properties \
  --print-metrics 2>&1 || true

echo ""
echo "Quota test completed. The Kafka broker should have throttled the producer."
echo "Check broker logs for throttle indicators (produce-throttle-time-avg)."
