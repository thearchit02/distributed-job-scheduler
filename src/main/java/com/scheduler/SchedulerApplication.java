package com.scheduler;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the Distributed Job Scheduler.
 *
 * Startup sequence:
 *  1. Spring Boot auto-configures DataSource (PostgreSQL via application.yml).
 *  2. WorkerPool#start() launches N worker threads.
 *  3. SchedulerService#resumeInterruptedJobs() re-queues any in-flight jobs
 *     from the last run so they resume from their checkpoints.
 *  4. REST API becomes available on port 8080.
 */
@SpringBootApplication
public class SchedulerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SchedulerApplication.class, args);
    }
}
