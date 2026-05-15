package com.auditlog.controller;

import com.auditlog.dto.EventRequest;
import com.auditlog.dto.ViolationMessage;
import com.auditlog.service.KafkaProducerService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

@RestController
public class EventController {

    private static final Set<String> VALID_TENANTS = Set.of("tenant-acme", "tenant-globex", "tenant-initech");

    private final KafkaProducerService kafkaService;

    public EventController(KafkaProducerService kafkaService) {
        this.kafkaService = kafkaService;
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "ok"));
    }

    @PostMapping("/events")
    public ResponseEntity<Map<String, String>> postEvent(
            @RequestHeader(value = "X-Tenant-ID", required = false) String tenantId,
            @RequestBody EventRequest body,
            HttpServletRequest request) {

        if (tenantId == null || !VALID_TENANTS.contains(tenantId)) {
            ViolationMessage violation = new ViolationMessage(
                    request.getRemoteAddr(),
                    tenantId,
                    Instant.now().toString(),
                    "invalid_tenant"
            );
            try {
                kafkaService.produceViolation(violation);
            } catch (Exception e) {
                System.err.println("Failed to produce violation: " + e.getMessage());
            }
            return ResponseEntity.status(401).body(Map.of("error", "Unauthorized"));
        }

        try {
            kafkaService.produceEvent(tenantId, body);
            return ResponseEntity.accepted().body(Map.of("status", "accepted"));
        } catch (Exception e) {
            System.err.println("Failed to produce event for " + tenantId + ": " + e.getMessage());
            return ResponseEntity.internalServerError().body(Map.of("error", "Internal server error"));
        }
    }
}
