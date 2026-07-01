package com.relayhub.event;

import com.relayhub.delivery.DeliverySummary;
import com.relayhub.destination.DestinationRecord;
import com.relayhub.destination.DestinationRepository;
import com.relayhub.observability.OperationalMetrics;
import com.relayhub.shared.BadRequestException;
import com.relayhub.shared.IdempotencyConflictException;
import com.relayhub.shared.JsonCanonicalizer;
import com.relayhub.shared.SqlTimestamps;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jdbi.v3.core.Jdbi;
import org.jdbi.v3.core.Handle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@Service
public class EventIntakeService {
    private static final String DELIVERY_REQUESTED_TOPIC = "relayhub.delivery.requested.v1";
    private static final Logger log = LoggerFactory.getLogger(EventIntakeService.class);

    private final Jdbi jdbi;
    private final DestinationRepository destinationRepository;
    private final EventQueryService eventQueryService;
    private final JsonCanonicalizer jsonCanonicalizer;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final OperationalMetrics operationalMetrics;

    public EventIntakeService(
        Jdbi jdbi,
        DestinationRepository destinationRepository,
        EventQueryService eventQueryService,
        JsonCanonicalizer jsonCanonicalizer,
        ObjectMapper objectMapper,
        Clock clock,
        OperationalMetrics operationalMetrics
    ) {
        this.jdbi = jdbi;
        this.destinationRepository = destinationRepository;
        this.eventQueryService = eventQueryService;
        this.jsonCanonicalizer = jsonCanonicalizer;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.operationalMetrics = operationalMetrics;
    }

    public SubmitEventResponse submit(SubmitEventRequest request) {
        validate(request);
        String eventType = request.eventType().trim();
        String idempotencyKey = request.idempotencyKey().trim();
        String canonicalPayload = jsonCanonicalizer.canonicalJson(request.payload());
        String requestHash = jsonCanonicalizer.requestHash(eventType, request.payload());
        SubmitEventResponse response = jdbi.inTransaction(handle -> submitInTransaction(
            handle,
            request.tenantId(),
            idempotencyKey,
            eventType,
            canonicalPayload,
            requestHash
        ));
        if (!response.idempotentReplay()) {
            operationalMetrics.eventAccepted();
        }
        log.atInfo()
            .addKeyValue("event_id", response.eventId())
            .addKeyValue("outcome", response.idempotentReplay() ? "idempotent_replay" : "accepted")
            .addKeyValue("delivery_count", response.deliveries().size())
            .log("event intake completed");
        return response;
    }

    private SubmitEventResponse submitInTransaction(
        Handle handle,
        UUID tenantId,
        String idempotencyKey,
        String eventType,
        String canonicalPayload,
        String requestHash
    ) {
        Optional<InboundEventRecord> existing = findByIdempotencyKey(handle, tenantId, idempotencyKey);
        if (existing.isPresent()) {
            InboundEventRecord event = existing.get();
            if (!event.requestHash().equals(requestHash)) {
                throw new IdempotencyConflictException(
                    "idempotencyKey already exists for this tenant with a different request"
                );
            }
            EventStatusResponse status = eventQueryService.getEvent(handle, event.eventId());
            return SubmitEventResponse.from(status, true);
        }

        Instant now = clock.instant();
        UUID eventId = UUID.randomUUID();
        insertInboundEvent(handle, eventId, tenantId, idempotencyKey, requestHash, eventType, canonicalPayload, now);

        List<DestinationRecord> destinations = destinationRepository.findEnabledForEventType(handle, eventType);
        for (DestinationRecord destination : destinations) {
            UUID deliveryId = UUID.randomUUID();
            String receiverIdempotencyKey = "relayhub-delivery-" + deliveryId;
            insertDelivery(handle, eventId, destination, deliveryId, canonicalPayload, receiverIdempotencyKey, now);
            insertOutboxMessage(handle, eventId, destination.destinationId(), deliveryId, now);
        }

        EventStatusResponse status = eventQueryService.getEvent(handle, eventId);
        return SubmitEventResponse.from(status, false);
    }

    private Optional<InboundEventRecord> findByIdempotencyKey(
        Handle handle,
        UUID tenantId,
        String idempotencyKey
    ) {
        return handle.createQuery("""
                SELECT *
                FROM inbound_events
                WHERE tenant_id = :tenantId
                  AND idempotency_key = :idempotencyKey
                """)
            .bind("tenantId", tenantId)
            .bind("idempotencyKey", idempotencyKey)
            .map((rs, ctx) -> new InboundEventRecord(
                rs.getObject("event_id", UUID.class),
                rs.getObject("tenant_id", UUID.class),
                rs.getString("idempotency_key"),
                rs.getString("request_hash"),
                rs.getString("event_type"),
                rs.getString("payload"),
                rs.getString("status"),
                SqlTimestamps.instant(rs, "created_at")
            ))
            .findOne();
    }

    private void insertInboundEvent(
        Handle handle,
        UUID eventId,
        UUID tenantId,
        String idempotencyKey,
        String requestHash,
        String eventType,
        String canonicalPayload,
        Instant now
    ) {
        handle.createUpdate("""
                INSERT INTO inbound_events (
                    event_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    event_type,
                    payload,
                    created_at
                )
                VALUES (
                    :eventId,
                    :tenantId,
                    :idempotencyKey,
                    :requestHash,
                    :eventType,
                    CAST(:payload AS jsonb),
                    :createdAt
                )
                """)
            .bind("eventId", eventId)
            .bind("tenantId", tenantId)
            .bind("idempotencyKey", idempotencyKey)
            .bind("requestHash", requestHash)
            .bind("eventType", eventType)
            .bind("payload", canonicalPayload)
            .bind("createdAt", now)
            .execute();
    }

    private void insertDelivery(
        Handle handle,
        UUID eventId,
        DestinationRecord destination,
        UUID deliveryId,
        String canonicalPayload,
        String receiverIdempotencyKey,
        Instant now
    ) {
        handle.createUpdate("""
                INSERT INTO deliveries (
                    delivery_id,
                    event_id,
                    destination_id,
                    destination_url,
                    destination_secret_ref,
                    destination_secret_version,
                    signing_version,
                    payload,
                    payload_hash,
                    receiver_idempotency_key,
                    created_at,
                    updated_at
                )
                VALUES (
                    :deliveryId,
                    :eventId,
                    :destinationId,
                    :destinationUrl,
                    :destinationSecretRef,
                    :destinationSecretVersion,
                    :signingVersion,
                    CAST(:payload AS jsonb),
                    :payloadHash,
                    :receiverIdempotencyKey,
                    :createdAt,
                    :updatedAt
                )
                """)
            .bind("deliveryId", deliveryId)
            .bind("eventId", eventId)
            .bind("destinationId", destination.destinationId())
            .bind("destinationUrl", destination.url())
            .bind("destinationSecretRef", destination.secretRef())
            .bind("destinationSecretVersion", destination.secretVersion())
            .bind("signingVersion", destination.signingVersion())
            .bind("payload", canonicalPayload)
            .bind("payloadHash", jsonCanonicalizer.sha256Hex(canonicalPayload))
            .bind("receiverIdempotencyKey", receiverIdempotencyKey)
            .bind("createdAt", now)
            .bind("updatedAt", now)
            .execute();
    }

    private void insertOutboxMessage(
        Handle handle,
        UUID eventId,
        UUID destinationId,
        UUID deliveryId,
        Instant now
    ) {
        handle.createUpdate("""
                INSERT INTO outbox_messages (
                    outbox_id,
                    logical_dedupe_key,
                    message_type,
                    aggregate_type,
                    aggregate_id,
                    topic,
                    kafka_key,
                    payload,
                    created_at,
                    updated_at
                )
                VALUES (
                    :outboxId,
                    :logicalDedupeKey,
                    'DELIVERY_REQUESTED',
                    'DELIVERY',
                    :deliveryId,
                    :topic,
                    :kafkaKey,
                    CAST(:payload AS jsonb),
                    :createdAt,
                    :updatedAt
                )
                """)
            .bind("outboxId", UUID.randomUUID())
            .bind("logicalDedupeKey", "delivery-requested:" + deliveryId)
            .bind("deliveryId", deliveryId)
            .bind("topic", DELIVERY_REQUESTED_TOPIC)
            .bind("kafkaKey", deliveryId.toString())
            .bind("payload", outboxPayload(eventId, destinationId, deliveryId, now))
            .bind("createdAt", now)
            .bind("updatedAt", now)
            .execute();
    }

    private String outboxPayload(UUID eventId, UUID destinationId, UUID deliveryId, Instant createdAt) {
        ObjectNode payload = objectMapper.createObjectNode();
        payload.put("messageVersion", 1);
        payload.put("eventId", eventId.toString());
        payload.put("destinationId", destinationId.toString());
        payload.put("deliveryId", deliveryId.toString());
        payload.put("createdAt", createdAt.toString());
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JacksonException exception) {
            throw new IllegalStateException("outbox payload could not be written", exception);
        }
    }

    private static void validate(SubmitEventRequest request) {
        if (request == null) {
            throw new BadRequestException("request body is required");
        }
        if (request.tenantId() == null) {
            throw new BadRequestException("tenantId is required");
        }
        if (request.idempotencyKey() == null || request.idempotencyKey().isBlank()) {
            throw new BadRequestException("idempotencyKey is required");
        }
        if (request.eventType() == null || request.eventType().isBlank()) {
            throw new BadRequestException("eventType is required");
        }
        if (request.payload() == null || request.payload().isNull()) {
            throw new BadRequestException("payload is required");
        }
    }
}
