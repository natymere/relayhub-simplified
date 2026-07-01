package com.relayhub.retry;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class RetryBackoffTest {
    private final Instant now = Instant.parse("2026-06-27T00:00:00Z");
    private final RetryBackoff backoff = new RetryBackoff(1_000, 30_000);

    /**
     * Verifies exponential retry growth and equal jitter across the lower and upper delay bounds.
     * This matters because retry spreading reduces synchronized load while retaining a predictable bounded policy.
     */
    @Test
    void appliesExponentialDelayAndEqualJitter() {
        assertThat(Duration.between(now, backoff.nextAttemptAt(now, 1, 0.0))).isEqualTo(Duration.ofMillis(500));
        assertThat(Duration.between(now, backoff.nextAttemptAt(now, 1, Math.nextDown(1.0))))
            .isEqualTo(Duration.ofSeconds(1));
        assertThat(Duration.between(now, backoff.nextAttemptAt(now, 2, 0.0))).isEqualTo(Duration.ofSeconds(1));
    }

    /**
     * Verifies that exponential growth is capped before jitter is applied.
     * This matters because high attempt numbers must not create unbounded or overflowed retry delays.
     */
    @Test
    void capsDelayBeforeApplyingJitter() {
        Duration minimum = Duration.between(now, backoff.nextAttemptAt(now, 20, 0.0));
        Duration maximum = Duration.between(now, backoff.nextAttemptAt(now, 20, Math.nextDown(1.0)));

        assertThat(minimum).isEqualTo(Duration.ofSeconds(15));
        assertThat(maximum).isEqualTo(Duration.ofSeconds(30));
    }
}
