package com.scheduler.api;

import java.util.Map;

/**
 * Incoming REST payload for job submission.
 *
 * Example body:
 * {
 *   "type": "BI_MIGRATION",
 *   "payload": {
 *     "source": "tableau",
 *     "target": "powerbi",
 *     "totalRecords": 5000
 *   },
 *   "maxRetries": 3
 * }
 */
public record JobRequest(
    String              type,
    Map<String, Object> payload,
    int                 maxRetries
) {}
