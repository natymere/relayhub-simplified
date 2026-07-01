package com.relayhub.retry;

import com.relayhub.config.RelayHubProperties;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class RetryBackoff {
    private final long baseDelayMs;
    private final long maxDelayMs;

    @Autowired
    public RetryBackoff(RelayHubProperties properties) {
        this(properties.retry().baseDelayMs(), properties.retry().maxDelayMs());
    }

    public RetryBackoff(long baseDelayMs, long maxDelayMs) {
        if (baseDelayMs <= 0 || maxDelayMs < baseDelayMs) {
            throw new IllegalArgumentException("retry delays must be positive and max must be at least base");
        }
        this.baseDelayMs = baseDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    public Instant nextAttemptAt(Instant now, int completedAttemptNumber) {
        return nextAttemptAt(now, completedAttemptNumber, ThreadLocalRandom.current().nextDouble());
    }

    Instant nextAttemptAt(Instant now, int completedAttemptNumber, double jitterFraction) {
        if (completedAttemptNumber < 1) {
            throw new IllegalArgumentException("completed attempt number must be positive");
        }
        long multiplier = 1L << Math.min(completedAttemptNumber - 1, 30);
        long uncapped;
        try {
            uncapped = Math.multiplyExact(baseDelayMs, multiplier);
        } catch (ArithmeticException exception) {
            uncapped = Long.MAX_VALUE;
        }
        long capped = Math.min(uncapped, maxDelayMs);
        double normalized = Math.max(0.0, Math.min(jitterFraction, Math.nextDown(1.0)));
        long jittered = Math.max(1L, Math.round(capped * (0.5 + normalized * 0.5)));
        return now.plus(Duration.ofMillis(jittered));
    }
}
