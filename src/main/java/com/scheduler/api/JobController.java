package com.scheduler.api;

import com.scheduler.SchedulerService;
import com.scheduler.model.Job;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * Minimal REST API for the job scheduler.
 *
 * Endpoints
 * ─────────
 *   POST   /jobs          – submit a new job
 *   GET    /jobs          – list all jobs
 *   GET    /jobs/{id}     – get a single job (includes checkpoint progress)
 *   DELETE /jobs/{id}     – cancel a job
 *   GET    /health        – simple liveness check
 */
@RestController
@RequestMapping("/jobs")
@RequiredArgsConstructor
public class JobController {

    private final SchedulerService schedulerService;

    // ── POST /jobs ────────────────────────────────────────────────────────────

    @PostMapping
    public ResponseEntity<Job> submit(@RequestBody JobRequest request) {
        Job job = Job.builder()
            .type(request.type())
            .payload(request.payload())
            .maxRetries(request.maxRetries() > 0 ? request.maxRetries() : 3)
            .build();

        Job saved = schedulerService.submit(job);
        return ResponseEntity.status(HttpStatus.CREATED).body(saved);
    }

    // ── GET /jobs ─────────────────────────────────────────────────────────────

    @GetMapping
    public List<Job> listAll() {
        return schedulerService.findAll();
    }

    // ── GET /jobs/{id} ────────────────────────────────────────────────────────

    @GetMapping("/{id}")
    public ResponseEntity<Job> getById(@PathVariable String id) {
        return schedulerService.find(id)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }

    // ── DELETE /jobs/{id} ─────────────────────────────────────────────────────

    @DeleteMapping("/{id}")
    public ResponseEntity<Map<String, String>> cancel(@PathVariable String id) {
        boolean cancelled = schedulerService.cancel(id);
        if (cancelled) {
            return ResponseEntity.ok(Map.of("status", "cancelled", "id", id));
        }
        return ResponseEntity.status(HttpStatus.CONFLICT)
            .body(Map.of("error", "Job not found or already in terminal state", "id", id));
    }

    // ── GET /health ───────────────────────────────────────────────────────────

    @GetMapping("/health")
    @RequestMapping(value = "/health", method = RequestMethod.GET)
    public Map<String, String> health() {
        return Map.of("status", "UP", "service", "distributed-job-scheduler");
    }
}
