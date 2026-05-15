package com.auditlog.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

public class ViolationMessage {
    @JsonProperty("source_ip")
    private String sourceIp;
    @JsonProperty("attempted_tenant_id")
    private String attemptedTenantId;
    private String timestamp;
    private String reason;

    public ViolationMessage() {}

    public ViolationMessage(String sourceIp, String attemptedTenantId, String timestamp, String reason) {
        this.sourceIp = sourceIp;
        this.attemptedTenantId = attemptedTenantId;
        this.timestamp = timestamp;
        this.reason = reason;
    }

    public String getSourceIp() { return sourceIp; }
    public void setSourceIp(String sourceIp) { this.sourceIp = sourceIp; }

    public String getAttemptedTenantId() { return attemptedTenantId; }
    public void setAttemptedTenantId(String attemptedTenantId) { this.attemptedTenantId = attemptedTenantId; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    public String getReason() { return reason; }
    public void setReason(String reason) { this.reason = reason; }
}
