package com.scheduler.retry;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Exponential backoff retry policy.
 *
 * Delays: 1s → 4s → 16s  (base^retryCount seconds, capped at MAX_DELAY_MS)
 *
 * This keeps pressure off a failing downstream system while still making
 * progress quickly in the happy path.
 */
@Slf4j
@Component
public class RetryPolicy {

    /** Backoff base in milliseconds. */
    private static final long BASE_DELAY_MS  = 1_000L;

    /** Maximum delay cap to prevent unbounded waits. */
    private static final long MAX_DELAY_MS   = 60_000L;

    /** Exponent applied to retry count. */
    private static final int  EXPONENT       = 4;

    /**
     * Compute the delay before the next retry attempt.
     *
     * @param retryCount number of attempts already made (0-based)
     * @return delay in milliseconds
     */
    public long delayForRetry(int retryCount) {
        long delay = BASE_DELAY_MS * (long) Math.pow(EXPONENT, retryCount);
        return Math.min(delay, MAX_DELAY_MS);
    }

    /**
     * Blocks the calling thread for the computed delay duration.
     * Interruption is re-raised so the worker can exit cleanly.
     */
    public void sleepBeforeRetry(int retryCount) throws InterruptedException {
        long delay = delayForRetry(retryCount);
        log.info("Retry backoff: waiting {}ms before retry attempt #{}", delay, retryCount + 1);
        Thread.sleep(delay);
    }
}
