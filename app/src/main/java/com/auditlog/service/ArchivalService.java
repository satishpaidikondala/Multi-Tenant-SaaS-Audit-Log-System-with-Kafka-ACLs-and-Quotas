package com.auditlog.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import io.minio.BucketExistsArgs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

@Service
public class ArchivalService {

    private final String kafkaBrokers;
    private final String archiveBucket;
    private final long archiveIntervalMs;
    private final MinioClient minioClient;
    private final Map<String, String> tenantPasswords;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public ArchivalService(
            @Value("${kafka.brokers}") String kafkaBrokers,
            @Value("${minio.archive.bucket}") String archiveBucket,
            @Value("${archive.interval.ms}") long archiveIntervalMs,
            @Value("${tenant.acme.password}") String acmePassword,
            @Value("${tenant.globex.password}") String globexPassword,
            @Value("${tenant.initech.password}") String initechPassword,
            MinioClient minioClient) {
        this.kafkaBrokers = kafkaBrokers;
        this.archiveBucket = archiveBucket;
        this.archiveIntervalMs = archiveIntervalMs;
        this.minioClient = minioClient;
        this.tenantPasswords = Map.of(
                "tenant-acme", acmePassword,
                "tenant-globex", globexPassword,
                "tenant-initech", initechPassword
        );
    }

    @Scheduled(fixedDelay = 60000, initialDelay = 0)
    public void runArchiveCycle() {
        System.out.println("Starting archive cycle...");
        long cutoffEpochMs = System.currentTimeMillis() - archiveIntervalMs;

        ensureBucket();

        for (String tenantId : tenantPasswords.keySet()) {
            try {
                archiveTenant(tenantId, cutoffEpochMs);
            } catch (Exception e) {
                System.err.println("Archival error for " + tenantId + ": " + e.getMessage());
            }
        }

        System.out.println("Archive cycle complete");
    }

    private void ensureBucket() {
        try {
            boolean exists = minioClient.bucketExists(BucketExistsArgs.builder().bucket(archiveBucket).build());
            if (!exists) {
                minioClient.makeBucket(MakeBucketArgs.builder().bucket(archiveBucket).build());
                System.out.println("Created bucket: " + archiveBucket);
            }
        } catch (Exception e) {
            System.err.println("Failed to ensure bucket: " + e.getMessage());
        }
    }

    private void archiveTenant(String tenantId, long cutoffEpochMs) throws Exception {
        String topic = "audit." + tenantId + ".events";
        String password = tenantPasswords.get(tenantId);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "audit." + tenantId + ".archive.group");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put("security.protocol", "SASL_PLAINTEXT");
        props.put("sasl.mechanism", "SCRAM-SHA-256");
        props.put("sasl.jaas.config",
                "org.apache.kafka.common.security.scram.ScramLoginModule required " +
                "username=\"" + tenantId + "\" password=\"" + password + "\";");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));

            Map<Integer, List<ConsumerRecord<String, String>>> batches = new HashMap<>();
            boolean keepPolling = true;
            int emptyPolls = 0;
            int maxEmptyPolls = 3;

            while (keepPolling && emptyPolls < maxEmptyPolls) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(2000));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    if (record.timestamp() <= cutoffEpochMs) {
                        batches.computeIfAbsent(record.partition(), k -> new ArrayList<>()).add(record);
                    } else {
                        // Encountered a message too new, we can stop polling for this partition
                        // For simplicity in this demo, we'll stop polling entirely since logs are chronological
                        keepPolling = false;
                        break;
                    }
                }
            }

            if (batches.isEmpty()) {
                return;
            }

            for (Map.Entry<Integer, List<ConsumerRecord<String, String>>> entry : batches.entrySet()) {
                int partition = entry.getKey();
                List<ConsumerRecord<String, String>> messages = entry.getValue();
                messages.sort(Comparator.comparingLong(ConsumerRecord::offset));

                long startOffset = messages.getFirst().offset();
                long lastOffset = messages.getLast().offset();
                String objectKey = String.format("%s/partition=%d/%020d.json", topic, partition, startOffset);

                List<Map<String, Object>> archiveData = new ArrayList<>();
                for (ConsumerRecord<String, String> msg : messages) {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("offset", msg.offset());
                    item.put("timestamp", Instant.ofEpochMilli(msg.timestamp()).toString());
                    item.put("value", msg.value());
                    archiveData.add(item);
                }

                String json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(archiveData);
                ByteArrayInputStream inputStream = new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8));

                minioClient.putObject(
                        PutObjectArgs.builder()
                                .bucket(archiveBucket)
                                .object(objectKey)
                                .stream(inputStream, json.getBytes(StandardCharsets.UTF_8).length, -1)
                                .contentType("application/json")
                                .build()
                );

                System.out.println("Archived " + messages.size() + " messages to " + objectKey);

                // Commit offset for this partition
                Map<org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> commitMap = new HashMap<>();
                commitMap.put(
                        new org.apache.kafka.common.TopicPartition(topic, partition),
                        new org.apache.kafka.clients.consumer.OffsetAndMetadata(lastOffset + 1)
                );
                consumer.commitSync(commitMap);
            }
        }
    }
}
