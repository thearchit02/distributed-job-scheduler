# Distributed Job Scheduler

> **Checkpointing job scheduler for long-running BI migrations.**  
> Jobs survive crashes and resume exactly where they left off.

---

## What This Solves

Enterprise BI migrations can run for hours — migrating thousands of reports from Tableau to Power BI, Looker to Metabase, etc. Without checkpointing, a single crash means restarting from zero.

This scheduler tracks fine-grained progress in PostgreSQL. On restart, every in-flight job resumes from its last saved checkpoint, not from the beginning.

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     REST API (Spring Boot)               │
│   POST /jobs   GET /jobs/{id}   DELETE /jobs/{id}       │
└──────────────────────────┬──────────────────────────────┘
                           │  submit / query
                           ▼
┌──────────────────────────────────────────────────────────┐
│                   SchedulerService                        │
│  • Persist-then-enqueue (durability guarantee)           │
│  • resumeInterruptedJobs() on startup                    │
└─────────────┬────────────────────────┬───────────────────┘
              │ enqueue                │ read/write
              ▼                        ▼
┌─────────────────────┐   ┌────────────────────────────────┐
│   In-Memory Queue   │   │         PostgreSQL              │
│  BlockingQueue      │   │                                │
│  (low latency)      │   │  jobs table                    │
└─────────┬───────────┘   │  • payload   (JSONB)           │
          │ poll          │  • checkpoint (JSONB)           │
          ▼               │  • status / retry_count        │
┌─────────────────────┐   └────────────────────────────────┘
│    Worker Pool      │             ▲
│  ThreadPoolExecutor │             │ saveCheckpoint()
│  (N=4 threads)      │─────────────┘  every BATCH_SIZE records
│                     │
│  ┌───────────────┐  │
│  │ JobHandler    │  │   ← Strategy pattern: one handler per job type
│  │ (BI_MIGRATION)│  │
│  └───────────────┘  │
└─────────────────────┘
         │ on failure
         ▼
┌─────────────────────┐
│    RetryPolicy      │
│  Exponential backoff│   1s → 4s → 16s → DEAD
└─────────────────────┘
```

---

## Key Design Decisions

### In-memory queue + PostgreSQL for durability
In-memory `BlockingQueue` gives sub-millisecond enqueue/dequeue latency. PostgreSQL provides crash recovery — every job is persisted *before* it's enqueued, so if the process dies between the two operations the job is safely recovered on restart.

### Checkpoint every N records, not every record
Writing a checkpoint after every single record would saturate the database. The `BIMigrationHandler` writes every 50 records by default, configurable per handler. Even a worst-case crash loses at most 50 records of progress.

### Exponential backoff: 1s → 4s → 16s
Failures are often transient (network blip, DB lock timeout). Backing off exponentially avoids hammering a struggling downstream system while still retrying quickly in the common case.

### Why not Kafka?
For single-node, moderate throughput (thousands of jobs/day), the in-memory + PostgreSQL stack is simpler to operate, debug, and reason about. Kafka adds significant operational overhead (brokers, ZooKeeper/KRaft, consumer groups). The trade-off note in the README is honest: Kafka would be right at 100k+ jobs/day across multiple nodes.

### Strategy pattern for job handlers
Each job type (`BI_MIGRATION`, `REPORT_EXPORT`, etc.) has its own `JobHandler` implementation. Adding a new job type is three lines: create a `@Component` that implements `JobHandler`, return the type string, write the processing logic. Zero changes to the scheduler core.

---

## Project Structure

```
src/main/java/com/scheduler/
├── SchedulerApplication.java       # Spring Boot entry point
├── SchedulerService.java           # Orchestration: submit, resume, cancel
├── model/
│   ├── Job.java                    # Core domain object
│   └── JobStatus.java              # PENDING → RUNNING → COMPLETED / DEAD
├── queue/
│   └── JobQueue.java               # BlockingQueue wrapper
├── worker/
│   ├── JobHandler.java             # Strategy interface
│   ├── BIMigrationHandler.java     # Example: Tableau → PowerBI migration
│   └── WorkerPool.java             # ThreadPoolExecutor + dispatch loop
├── persistence/
│   └── JobRepository.java          # PostgreSQL CRUD + checkpoint write
├── retry/
│   └── RetryPolicy.java            # Exponential backoff calculation
└── api/
    ├── JobController.java          # REST endpoints
    └── JobRequest.java             # POST /jobs request DTO

src/main/resources/
├── application.yml                 # DataSource, thread count, ports
└── schema.sql                      # Idempotent DDL (runs on startup)
```

---

## How to Run

### Prerequisites
- Java 17+
- Maven 3.8+
- PostgreSQL 14+ running locally

### 1. Create the database
```sql
CREATE DATABASE job_scheduler;
```
The schema is created automatically on first startup via `schema.sql`.

### 2. Configure credentials
Edit `src/main/resources/application.yml`:
```yaml
spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/job_scheduler
    username: your_user
    password: your_password
```

### 3. Run
```bash
git clone https://github.com/your-handle/distributed-job-scheduler
cd distributed-job-scheduler
mvn spring-boot:run
```

---

## API Examples

### Submit a job
```bash
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "type": "BI_MIGRATION",
    "payload": {
      "source": "tableau",
      "target": "powerbi",
      "totalRecords": 5000
    },
    "maxRetries": 3
  }'
```

**Response:**
```json
{
  "id": "a3f2c1d0-...",
  "type": "BI_MIGRATION",
  "status": "PENDING",
  "retryCount": 0,
  "payload": { "source": "tableau", "target": "powerbi", "totalRecords": 5000 },
  "checkpoint": null,
  "createdAt": "2024-01-15T10:30:00Z"
}
```

### Poll job progress (includes live checkpoint)
```bash
curl http://localhost:8080/jobs/a3f2c1d0-...
```
```json
{
  "id": "a3f2c1d0-...",
  "status": "RUNNING",
  "checkpoint": {
    "processedRecords": 450,
    "totalRecords": 5000,
    "lastBatchEnd": 449,
    "source": "tableau",
    "target": "powerbi"
  }
}
```

### Cancel a job
```bash
curl -X DELETE http://localhost:8080/jobs/a3f2c1d0-...
```

---

## Retry Behaviour

| Attempt | Delay before retry |
|---------|-------------------|
| 1st failure | 1 second |
| 2nd failure | 4 seconds |
| 3rd failure | 16 seconds |
| 4th failure | Marked `DEAD` |

Delays are configurable in `RetryPolicy.java`.

---

## Adding a New Job Type

1. Create a Spring `@Component` implementing `JobHandler`:

```java
@Component
public class ReportExportHandler implements JobHandler {

    @Override
    public String getType() { return "REPORT_EXPORT"; }

    @Override
    public void execute(Job job, CheckpointSaver save) throws Exception {
        int startPage = job.checkpointInt("lastPage");
        // ... process pages, calling save.save(...) every N pages
    }
}
```

2. Submit jobs with `"type": "REPORT_EXPORT"`. Done.

---

## Trade-offs & Future Improvements

| Current | Production upgrade |
|---------|-------------------|
| Single node | Multi-node with Redis distributed locking (`SETNX` on job ID) |
| Pull-based workers | Push-based via webhooks on job completion |
| In-memory queue lost on crash | Recovered from PostgreSQL on restart (this is already implemented) |
| No auth on REST API | Add Spring Security + API key middleware |
| Manual polling for progress | Server-Sent Events (SSE) stream for live progress |
| Fixed thread pool | Dynamic scaling via `ThreadPoolTaskExecutor` based on queue depth |

---

## Line Count

| File | Lines |
|------|-------|
| `Job.java` | ~90 |
| `WorkerPool.java` | ~130 |
| `SchedulerService.java` | ~80 |
| `JobRepository.java` | ~120 |
| `BIMigrationHandler.java` | ~70 |
| `JobController.java` | ~70 |
| Supporting classes | ~80 |
| **Total** | **~640** |

---

## License

MIT
