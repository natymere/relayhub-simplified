package com.relayhub.mockreceiver;

import com.relayhub.http.WebhookHttpClient;
import java.time.Clock;
import java.util.List;
import org.jdbi.v3.core.Jdbi;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletRequest;

@RestController
@RequestMapping("/mock")
class MockReceiverController {
    private final MockReceiverStore store;
    private final Jdbi jdbi;
    private final Clock clock;

    MockReceiverController(MockReceiverStore store, Jdbi jdbi, Clock clock) {
        this.store = store;
        this.jdbi = jdbi;
        this.clock = clock;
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
        return ResponseEntity.noContent().build();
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
