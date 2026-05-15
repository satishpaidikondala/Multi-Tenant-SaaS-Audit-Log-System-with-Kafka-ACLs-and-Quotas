package com.auditlog.service;

import com.auditlog.dto.EventRequest;
import com.auditlog.dto.ViolationMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import jakarta.annotation.PreDestroy;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class KafkaProducerService {

    private final String kafkaBrokers;
    private final String adminPassword;
    private final Map<String, String> tenantPasswords;
    private final Map<String, KafkaProducer<String, String>> producers = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper = new ObjectMapper();

    public KafkaProducerService(
            @Value("${kafka.brokers}") String kafkaBrokers,
            @Value("${kafka.admin.password}") String adminPassword,
            @Value("${tenant.acme.password}") String acmePassword,
            @Value("${tenant.globex.password}") String globexPassword,
            @Value("${tenant.initech.password}") String initechPassword) {
        this.kafkaBrokers = kafkaBrokers;
        this.adminPassword = adminPassword;
        this.tenantPasswords = Map.of(
                "tenant-acme", acmePassword,
                "tenant-globex", globexPassword,
                "tenant-initech", initechPassword
        );
    }

    private KafkaProducer<String, String> createProducer(String username, String password) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put("security.protocol", "SASL_PLAINTEXT");
        props.put("sasl.mechanism", "SCRAM-SHA-256");
        props.put("sasl.jaas.config",
                "org.apache.kafka.common.security.scram.ScramLoginModule required " +
                "username=\"" + username + "\" password=\"" + password + "\";");
        return new KafkaProducer<>(props);
    }

    private KafkaProducer<String, String> getOrCreateProducer(String username) {
        return producers.computeIfAbsent(username, u -> {
            String password;
            if ("admin".equals(u)) {
                password = adminPassword;
            } else {
                password = tenantPasswords.get(u);
            }
            if (password == null) {
                throw new IllegalArgumentException("Unknown tenant: " + u);
            }
            return createProducer(u, password);
        });
    }

    public void produceEvent(String tenantId, EventRequest event) throws Exception {
        KafkaProducer<String, String> producer = getOrCreateProducer(tenantId);
        String topic = "audit." + tenantId + ".events";
        String value = objectMapper.writeValueAsString(event);
        producer.send(new ProducerRecord<>(topic, value)).get();
    }

    public void produceViolation(ViolationMessage violation) throws Exception {
        KafkaProducer<String, String> producer = getOrCreateProducer("admin");
        String value = objectMapper.writeValueAsString(violation);
        producer.send(new ProducerRecord<>("audit.violations", value)).get();
    }

    @PreDestroy
    public void shutdown() {
        producers.values().forEach(KafkaProducer::close);
    }
}
