package com.scheduler.worker;

import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import com.scheduler.persistence.JobRepository;
import com.scheduler.queue.JobQueue;
import com.scheduler.retry.RetryPolicy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

/**
 * Thread pool that continuously polls the {@link JobQueue} and
 * executes jobs via the appropriate {@link JobHandler}.
 *
 * Lifecycle
 * ─────────
 *  1. {@link #start()} spins up {@code worker.threads} dispatcher threads.
 *  2. Each dispatcher polls the queue with a short timeout so it can react to
 *     shutdown signals without spinning.
 *  3. On job failure the dispatcher applies retry/backoff logic and either
 *     re-enqueues the job or marks it DEAD.
 *  4. {@link #stop()} gracefully drains the pool on application shutdown.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WorkerPool {

    @Value("${scheduler.worker.threads:4}")
    private int workerThreads;

    @Value("${scheduler.poll.timeout-ms:500}")
    private long pollTimeoutMs;

    private final JobQueue         queue;
    private final JobRepository    repository;
    private final RetryPolicy      retryPolicy;
    private final List<JobHandler> handlers;      // Spring auto-collects all beans

    private ExecutorService executor;
    private volatile boolean running = false;

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    @PostConstruct
    public void start() {
        running  = true;
        executor = Executors.newFixedThreadPool(workerThreads,
            r -> {
                Thread t = new Thread(r, "job-worker-" + System.nanoTime());
                t.setDaemon(true);
                return t;
            });

        for (int i = 0; i < workerThreads; i++) {
            executor.submit(this::dispatchLoop);
        }
        log.info("WorkerPool started with {} threads", workerThreads);
    }

    @PreDestroy
    public void stop() {
        log.info("WorkerPool shutting down…");
        running = false;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("WorkerPool stopped");
    }

    // ── Dispatch loop (runs on every worker thread) ───────────────────────────

    private void dispatchLoop() {
        while (running) {
            try {
                Job job = queue.poll(pollTimeoutMs);
                if (job != null) {
                    executeJob(job);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Unexpected error in dispatch loop", e);
            }
        }
    }

    // ── Job execution ─────────────────────────────────────────────────────────

    private void executeJob(Job job) {
        log.info("[{}] Worker picked up job (type={}, retry={})",
            job.getId(), job.getType(), job.getRetryCount());

        // Mark RUNNING
        job.setStatus(JobStatus.RUNNING);
        job.setStartedAt(Instant.now());
        repository.update(job);

        JobHandler handler = findHandler(job.getType());
        if (handler == null) {
            fail(job, "No handler registered for type: " + job.getType());
            return;
        }

        try {
            handler.execute(job, checkpoint -> persistCheckpoint(job, checkpoint));

            // ── Success ───────────────────────────────────────────────────────
            job.setStatus(JobStatus.COMPLETED);
            job.setCompletedAt(Instant.now());
            repository.update(job);
            log.info("[{}] Job completed successfully", job.getId());

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            // Save progress so we can resume; status stays RUNNING until restart
            repository.update(job);
            log.warn("[{}] Worker interrupted; checkpoint preserved", job.getId());

        } catch (Exception e) {
            log.warn("[{}] Job failed (attempt {}): {}", job.getId(), job.getRetryCount() + 1, e.getMessage());
            handleFailure(job, e);
        }
    }

    private void handleFailure(Job job, Exception cause) {
        job.setRetryCount(job.getRetryCount() + 1);
        job.setFailureReason(cause.getMessage());

        if (job.isRetryable()) {
            job.setStatus(JobStatus.FAILED);
            repository.update(job);
            log.info("[{}] Scheduling retry #{} with backoff", job.getId(), job.getRetryCount());

            try {
                retryPolicy.sleepBeforeRetry(job.getRetryCount() - 1);
                job.setStatus(JobStatus.PENDING);
                repository.update(job);
                queue.enqueue(job);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        } else {
            fail(job, cause.getMessage());
        }
    }

    private void fail(Job job, String reason) {
        job.setStatus(JobStatus.DEAD);
        job.setFailureReason(reason);
        job.setCompletedAt(Instant.now());
        repository.update(job);
        log.error("[{}] Job marked DEAD after {} attempts. Reason: {}",
            job.getId(), job.getRetryCount(), reason);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private void persistCheckpoint(Job job, Map<String, Object> checkpoint) {
        job.setCheckpoint(checkpoint);
        repository.saveCheckpoint(job.getId(), checkpoint);
    }

    private JobHandler findHandler(String type) {
        return handlers.stream()
            .filter(h -> h.getType().equalsIgnoreCase(type))
            .findFirst()
            .orElse(null);
    }
}
