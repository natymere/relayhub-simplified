package com.relayhub.mockreceiver;

import com.relayhub.http.WebhookHttpClient;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import org.jdbi.v3.core.Jdbi;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/mock")
class MockReceiverController {
    private final MockReceiverStore store;
    private final Jdbi jdbi;
    private final Clock clock;
    private final Duration slowResponse;

    MockReceiverController(
        MockReceiverStore store,
        Jdbi jdbi,
        Clock clock,
        @Value("${relayhub.mock-receiver.slow-response-ms}") long slowResponseMs
    ) {
        this.store = store;
        this.jdbi = jdbi;
        this.clock = clock;
        this.slowResponse = Duration.ofMillis(slowResponseMs);
    }

    @GetMapping("/received")
    List<ReceivedWebhookResponse> received() {
        return store.all().stream()
            .map(ReceivedWebhookResponse::from)
            .toList();
    }

    @PostMapping("/**")
    ResponseEntity<Void> receive(
        HttpServletRequest request,
        @RequestBody(required = false) String body,
        @RequestHeader(name = WebhookHttpClient.IDEMPOTENCY_HEADER, required = false) String receiverIdempotencyKey,
        @RequestHeader(name = WebhookHttpClient.SIGNING_VERSION_HEADER, required = false) String signingVersion
    ) {
        store.enter();
        try {
            delayIfRequested(request.getRequestURI());
            ReceiverVisibility visibility = visibility(receiverIdempotencyKey);
            store.record(new ReceivedWebhook(
                request.getRequestURI(),
                body == null ? "" : body,
                receiverIdempotencyKey,
                signingVersion,
                visibility.deliveryStatus(),
                visibility.runningAttempts(),
                clock.instant()
            ));
            return response(request.getRequestURI(), receiverIdempotencyKey);
        } finally {
            store.leave();
        }
    }

    private ResponseEntity<Void> response(String requestUri, String receiverIdempotencyKey) {
        int requestNumber = store.incrementRequestCount(receiverIdempotencyKey);
        if (requestUri.contains("status-400")) {
            return ResponseEntity.badRequest().build();
        }
        if (requestUri.contains("status-429")) {
            return ResponseEntity.status(429).build();
        }
        if (requestUri.contains("status-503")) {
            return ResponseEntity.status(503).build();
        }
        if (requestUri.contains("transient-once") && requestNumber == 1) {
            return ResponseEntity.status(503).build();
        }
        return ResponseEntity.noContent().build();
    }

    private void delayIfRequested(String requestUri) {
        if (!requestUri.contains("slow") || slowResponse.isZero() || slowResponse.isNegative()) {
            return;
        }
        try {
            Thread.sleep(slowResponse.toMillis());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    private ReceiverVisibility visibility(String receiverIdempotencyKey) {
        if (receiverIdempotencyKey == null || receiverIdempotencyKey.isBlank()) {
            return new ReceiverVisibility(null, 0);
        }
        return jdbi.withHandle(handle -> handle.createQuery("""
                SELECT
                    d.status AS delivery_status,
                    count(da.attempt_id) FILTER (WHERE da.status = 'RUNNING') AS running_attempts
                FROM deliveries d
                LEFT JOIN delivery_attempts da
                  ON da.delivery_id = d.delivery_id
                WHERE d.receiver_idempotency_key = :receiverIdempotencyKey
                GROUP BY d.delivery_id, d.status
                """)
            .bind("receiverIdempotencyKey", receiverIdempotencyKey)
            .map((rs, ctx) -> new ReceiverVisibility(
                rs.getString("delivery_status"),
                rs.getInt("running_attempts")
            ))
            .findOne()
            .orElse(new ReceiverVisibility(null, 0)));
    }

    private record ReceiverVisibility(String deliveryStatus, int runningAttempts) {
    }
}
