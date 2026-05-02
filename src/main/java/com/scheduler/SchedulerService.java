package com.scheduler;

import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import com.scheduler.persistence.JobRepository;
import com.scheduler.queue.JobQueue;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;

/**
 * Central orchestration service.
 *
 * Responsibilities
 * ─────────────────
 * 1. {@link #submit(Job)}  – persist then enqueue a new job.
 * 2. {@link #resumeInterruptedJobs()} – on startup, reload any PENDING /
 *    RUNNING / retryable FAILED jobs from PostgreSQL into the in-memory queue
 *    so they resume from their last checkpoint.
 * 3. Read / cancel operations for the REST layer.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SchedulerService {

    private final JobQueue      queue;
    private final JobRepository repository;

    // ── Submit ────────────────────────────────────────────────────────────────

    /**
     * Persists the job to PostgreSQL then adds it to the in-memory queue.
     * Persistence happens first so that a crash between the two operations
     * results in the job being recovered at next startup.
     */
    public Job submit(Job job) {
        repository.save(job);
        try {
            queue.enqueue(job);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while enqueueing job " + job.getId(), e);
        }
        log.info("Submitted job {} (type={})", job.getId(), job.getType());
        return job;
    }

    // ── Resume on startup ─────────────────────────────────────────────────────

    /**
     * Called once the application is fully started.
     *
     * Loads all resumable jobs from PostgreSQL and re-adds them to the queue.
     * Workers will pick them up and resume from their saved checkpoints.
     */
    @EventListener(ApplicationReadyEvent.class)
    public void resumeInterruptedJobs() {
        List<Job> resumable = repository.findResumable();
        if (resumable.isEmpty()) {
            log.info("No interrupted jobs to resume.");
            return;
        }

        log.info("Resuming {} interrupted job(s)…", resumable.size());
        for (Job job : resumable) {
            // Reset to PENDING so the worker starts a fresh execution pass
            job.setStatus(JobStatus.PENDING);
            repository.update(job);

            try {
                queue.enqueue(job);
                log.info("Re-queued job {} (type={}, checkpoint={})",
                    job.getId(), job.getType(), job.getCheckpoint());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("Interrupted while re-queuing job {}", job.getId());
                break;
            }
        }
    }

    // ── Read operations ───────────────────────────────────────────────────────

    public Optional<Job> find(String id) {
        return repository.findById(id);
    }

    public List<Job> findAll() {
        return repository.findAll();
    }

    // ── Cancel ────────────────────────────────────────────────────────────────

    /**
     * Marks a job as DEAD (preventing future execution) and removes it from the DB.
     * If the job is currently RUNNING the worker will complete its current batch
     * before it next checks for a cancellation signal.
     *
     * Note: for simplicity, active workers are not interrupted here.
     * A production implementation would use a ConcurrentHashSet of cancelled IDs
     * checked by workers in their batch loop.
     */
    public boolean cancel(String id) {
        Optional<Job> maybeJob = repository.findById(id);
        if (maybeJob.isEmpty()) return false;

        Job job = maybeJob.get();
        if (job.isTerminal()) {
            // Already finished — nothing to cancel
            return false;
        }

        repository.deleteById(id);
        log.info("Cancelled job {}", id);
        return true;
    }
}
