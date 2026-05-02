package com.scheduler.model;

/**
 * Lifecycle states for a Job.
 *
 * State machine:
 *
 *   PENDING ──► RUNNING ──► COMPLETED
 *      ▲           │
 *      │    (fail) │
 *      └───────────┘  (retry < maxRetries)
 *                 │
 *                 └──► DEAD  (retry >= maxRetries)
 */
public enum JobStatus {
    /** Waiting in the queue to be picked up by a worker. */
    PENDING,

    /** Actively being executed by a worker thread. */
    RUNNING,

    /** Finished successfully. Terminal state. */
    COMPLETED,

    /** Encountered an error during execution. Will be retried. */
    FAILED,

    /** Exhausted all retry attempts. Terminal state. */
    DEAD
}
