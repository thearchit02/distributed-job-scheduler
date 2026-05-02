package com.scheduler.queue;

import com.scheduler.model.Job;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * In-memory job queue backed by a {@link LinkedBlockingQueue}.
 *
 * Design rationale
 * ────────────────
 * • Low latency: no network hop for enqueue/dequeue.
 * • Durability via PostgreSQL: every enqueued job is first persisted to the DB
 *   so that on restart the scheduler can reload PENDING/RUNNING jobs.
 * • Trade-off: queue state is lost on crash, but the persistence layer
 *   compensates at startup (see {@code SchedulerService#resumeInterruptedJobs}).
 */
@Slf4j
@Component
public class JobQueue {

    private static final int QUEUE_CAPACITY = 10_000;

    private final BlockingQueue<Job> queue = new LinkedBlockingQueue<>(QUEUE_CAPACITY);

    /**
     * Adds a job to the tail of the queue.
     * Blocks if the queue is full (back-pressure).
     */
    public void enqueue(Job job) throws InterruptedException {
        log.debug("Enqueueing job {} (type={})", job.getId(), job.getType());
        queue.put(job);
    }

    /**
     * Retrieves and removes the head of the queue,
     * waiting up to {@code timeoutMs} milliseconds if necessary.
     *
     * @return the next job, or {@code null} if the timeout elapsed
     */
    public Job poll(long timeoutMs) throws InterruptedException {
        return queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
    }

    /** Current number of jobs waiting in the queue. */
    public int size() {
        return queue.size();
    }

    /** {@code true} if the queue contains no jobs. */
    public boolean isEmpty() {
        return queue.isEmpty();
    }
}
