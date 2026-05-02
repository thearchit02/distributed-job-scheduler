package com.scheduler.worker;

import com.scheduler.model.Job;

/**
 * Strategy interface for job execution.
 *
 * Each concrete handler encapsulates the logic for one job type and is
 * responsible for:
 *   1. Reading its resume point from {@code job.getCheckpoint()}.
 *   2. Processing work in small batches.
 *   3. Calling {@code checkpointSaver} after every batch so progress
 *      is durably persisted.
 *
 * Handlers must be stateless — all mutable state lives in the {@link Job}.
 */
public interface JobHandler {

    /** The job type this handler processes (e.g. "BI_MIGRATION"). */
    String getType();

    /**
     * Execute the job.
     *
     * @param job              the job to execute (includes checkpoint if resuming)
     * @param checkpointSaver  call this after each batch to persist progress
     * @throws Exception       any unhandled exception will trigger retry logic
     */
    void execute(Job job, CheckpointSaver checkpointSaver) throws Exception;

    /** Functional interface so handlers can write checkpoints without coupling to the repo. */
    @FunctionalInterface
    interface CheckpointSaver {
        void save(java.util.Map<String, Object> checkpoint);
    }
}
