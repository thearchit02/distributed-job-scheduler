package com.scheduler.persistence;

import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * PostgreSQL-backed repository for {@link Job} persistence.
 *
 * Responsibilities
 * ─────────────────
 * 1. Persist new jobs (INSERT).
 * 2. Update job status / checkpoint on every state transition.
 * 3. Load interrupted jobs on scheduler startup (PENDING / RUNNING).
 * 4. Provide REST-facing read operations.
 */
@Slf4j
@Repository
@RequiredArgsConstructor
public class JobRepository {

    private final JdbcTemplate jdbc;

    // ── Write operations ──────────────────────────────────────────────────────

    /** Persists a brand-new job.  Called by SchedulerService before enqueue. */
    public void save(Job job) {
        jdbc.update("""
            INSERT INTO jobs
              (id, type, status, retry_count, max_retries,
               created_at, started_at, completed_at, failure_reason,
               payload, checkpoint)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb)
            """,
            job.getId(),
            job.getType(),
            job.getStatus().name(),
            job.getRetryCount(),
            job.getMaxRetries(),
            toTs(job.getCreatedAt()),
            toTs(job.getStartedAt()),
            toTs(job.getCompletedAt()),
            job.getFailureReason(),
            Job.toJson(job.getPayload()),
            Job.toJson(job.getCheckpoint())
        );
        log.debug("Saved job {}", job.getId());
    }

    /** Full update — called after every status transition. */
    public void update(Job job) {
        jdbc.update("""
            UPDATE jobs SET
              status         = ?,
              retry_count    = ?,
              started_at     = ?,
              completed_at   = ?,
              failure_reason = ?,
              checkpoint     = ?::jsonb
            WHERE id = ?
            """,
            job.getStatus().name(),
            job.getRetryCount(),
            toTs(job.getStartedAt()),
            toTs(job.getCompletedAt()),
            job.getFailureReason(),
            Job.toJson(job.getCheckpoint()),
            job.getId()
        );
    }

    /**
     * Lightweight checkpoint-only update, called frequently by workers
     * to avoid full-row rewrites under high throughput.
     */
    public void saveCheckpoint(String jobId, java.util.Map<String, Object> checkpoint) {
        jdbc.update("""
            UPDATE jobs SET checkpoint = ?::jsonb WHERE id = ?
            """,
            Job.toJson(checkpoint),
            jobId
        );
        log.debug("Checkpoint saved for job {}", jobId);
    }

    // ── Read operations ───────────────────────────────────────────────────────

    public Optional<Job> findById(String id) {
        List<Job> results = jdbc.query(
            "SELECT * FROM jobs WHERE id = ?",
            ROW_MAPPER,
            id
        );
        return results.stream().findFirst();
    }

    public List<Job> findAll() {
        return jdbc.query("SELECT * FROM jobs ORDER BY created_at DESC", ROW_MAPPER);
    }

    /**
     * Returns all jobs that were in-flight or pending when the scheduler
     * last shut down — used during startup to rehydrate the in-memory queue.
     */
    public List<Job> findResumable() {
        return jdbc.query("""
            SELECT * FROM jobs
            WHERE status IN ('PENDING', 'RUNNING', 'FAILED')
              AND retry_count < max_retries
            ORDER BY created_at ASC
            """,
            ROW_MAPPER
        );
    }

    // ── Delete ────────────────────────────────────────────────────────────────

    public void deleteById(String id) {
        jdbc.update("DELETE FROM jobs WHERE id = ?", id);
    }

    // ── Row mapper ────────────────────────────────────────────────────────────

    private static final RowMapper<Job> ROW_MAPPER = new JobRowMapper();

    private static class JobRowMapper implements RowMapper<Job> {
        @Override
        public Job mapRow(ResultSet rs, int rowNum) throws SQLException {
            return Job.builder()
                .id(rs.getString("id"))
                .type(rs.getString("type"))
                .status(JobStatus.valueOf(rs.getString("status")))
                .retryCount(rs.getInt("retry_count"))
                .maxRetries(rs.getInt("max_retries"))
                .createdAt(toInstant(rs.getTimestamp("created_at")))
                .startedAt(toInstant(rs.getTimestamp("started_at")))
                .completedAt(toInstant(rs.getTimestamp("completed_at")))
                .failureReason(rs.getString("failure_reason"))
                .payload(Job.fromJson(rs.getString("payload")))
                .checkpoint(Job.fromJson(rs.getString("checkpoint")))
                .build();
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static Timestamp toTs(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }
}
