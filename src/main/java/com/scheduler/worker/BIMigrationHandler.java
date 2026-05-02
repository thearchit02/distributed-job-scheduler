package com.scheduler.worker;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import com.scheduler.model.Job;

import java.util.Map;

/**
 * Example handler simulating a long-running BI migration job.
 *
 * Demonstrates:
 *  ● Resume from checkpoint  – skips already-processed records on restart.
 *  ● Periodic checkpointing  – saves progress every BATCH_SIZE records.
 *  ● Simulated processing    – replace processRecord() with real ETL logic.
 */
@Slf4j
@Component
public class BIMigrationHandler implements JobHandler {

    private static final int BATCH_SIZE         = 50;   // checkpoint every N records
    private static final int SIMULATED_TOTAL    = 1000; // total records per job

    @Override
    public String getType() {
        return "BI_MIGRATION";
    }

    @Override
    public void execute(Job job, CheckpointSaver checkpointSaver) throws Exception {

        // ── Resume point ──────────────────────────────────────────────────────
        int startFrom = job.checkpointInt("processedRecords");
        int total     = getTotal(job);

        String source = (String) job.getPayload().getOrDefault("source", "unknown");
        String target = (String) job.getPayload().getOrDefault("target", "unknown");

        log.info("[{}] Starting BI migration: {} → {}  ({}/{} records already done)",
            job.getId(), source, target, startFrom, total);

        // ── Process in batches ────────────────────────────────────────────────
        for (int i = startFrom; i < total; i++) {

            processRecord(job.getId(), i, source, target);

            // Save checkpoint at every BATCH_SIZE boundary
            if ((i + 1) % BATCH_SIZE == 0 || i == total - 1) {
                int processed = i + 1;
                Map<String, Object> cp = Map.of(
                    "processedRecords", processed,
                    "totalRecords",     total,
                    "lastBatchEnd",     i,
                    "source",           source,
                    "target",           target
                );
                checkpointSaver.save(cp);
                log.info("[{}] Checkpoint saved: {}/{}", job.getId(), processed, total);
            }
        }

        log.info("[{}] BI migration complete: {} records migrated from {} to {}",
            job.getId(), total, source, target);
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    /** Simulate processing a single record.  Replace with real ETL logic. */
    private void processRecord(String jobId, int index, String source, String target)
            throws InterruptedException {
        // Simulate variable processing time (2–10 ms per record)
        Thread.sleep(2 + (index % 5) * 2L);

        // Simulate occasional transient error (~0.1% of records)
        if (index % 1000 == 999) {
            throw new RuntimeException("Simulated transient error at record " + index);
        }

        log.trace("[{}] Migrated record {} ({} → {})", jobId, index, source, target);
    }

    private int getTotal(Job job) {
        Object v = job.getPayload().get("totalRecords");
        if (v instanceof Number n) return n.intValue();
        return SIMULATED_TOTAL;
    }
}
