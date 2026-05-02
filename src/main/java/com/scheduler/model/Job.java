package com.scheduler.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Core domain object representing a schedulable unit of work.
 *
 * A Job carries:
 *  - identity (id, type)
 *  - lifecycle state (status, timestamps, retryCount)
 *  - payload  – arbitrary input supplied by the caller
 *  - checkpoint – mutable progress state written by the worker
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class Job {

    // ── Identity ──────────────────────────────────────────────────────────────

    /** Globally unique job identifier. */
    @Builder.Default
    private String id = UUID.randomUUID().toString();

    /** Logical job type used to route work to the correct handler. */
    private String type;

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    @Builder.Default
    private JobStatus status = JobStatus.PENDING;

    @Builder.Default
    private int retryCount = 0;

    /** Maximum attempts before the job is marked DEAD. */
    @Builder.Default
    private int maxRetries = 3;

    @Builder.Default
    private Instant createdAt = Instant.now();

    private Instant startedAt;
    private Instant completedAt;
    private String  failureReason;

    // ── Payload ───────────────────────────────────────────────────────────────

    /**
     * Caller-supplied input. Stored as a JSON string in PostgreSQL,
     * deserialized to Map for in-process use.
     */
    private Map<String, Object> payload;

    // ── Checkpoint ────────────────────────────────────────────────────────────

    /**
     * Worker-owned progress state.  Examples:
     *   { "processedRecords": 450, "totalRecords": 1000, "lastBatchId": "batch-45" }
     *
     * Written by the worker periodically; read on resume.
     */
    private Map<String, Object> checkpoint;

    // ── Convenience helpers ───────────────────────────────────────────────────

    public boolean isRetryable() {
        return retryCount < maxRetries;
    }

    public boolean isTerminal() {
        return status == JobStatus.COMPLETED
            || status == JobStatus.DEAD;
    }

    /**
     * Returns a safe integer checkpoint value (0 if absent).
     * e.g. job.checkpointInt("processedRecords")
     */
    public int checkpointInt(String key) {
        if (checkpoint == null) return 0;
        Object v = checkpoint.get(key);
        if (v instanceof Number n) return n.intValue();
        return 0;
    }

    /** Serialise payload/checkpoint maps to JSON strings for JDBC storage. */
    public static String toJson(Map<String, Object> map) {
        if (map == null) return "{}";
        try {
            return new ObjectMapper().writeValueAsString(map);
        } catch (Exception e) {
            return "{}";
        }
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> fromJson(String json) {
        if (json == null || json.isBlank()) return Map.of();
        try {
            return new ObjectMapper().readValue(json, Map.class);
        } catch (Exception e) {
            return Map.of();
        }
    }
}
