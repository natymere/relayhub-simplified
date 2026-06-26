package com.relayhub.destination;

import com.relayhub.shared.BadRequestException;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import jakarta.servlet.http.HttpServletRequest;

@Service
public class DestinationService {
    private final DestinationRepository destinationRepository;
    private final Clock clock;
    private final String mockReceiverBaseUrl;
    private final ObjectProvider<HttpServletRequest> requestProvider;

    public DestinationService(
        DestinationRepository destinationRepository,
        Clock clock,
        @Value("${relayhub.mock-receiver.base-url}") String mockReceiverBaseUrl,
        ObjectProvider<HttpServletRequest> requestProvider
    ) {
        this.destinationRepository = destinationRepository;
        this.clock = clock;
        this.mockReceiverBaseUrl = trimTrailingSlash(mockReceiverBaseUrl);
        this.requestProvider = requestProvider;
    }

    public DestinationResponse create(CreateDestinationRequest request) {
        Instant now = clock.instant();
        String name = required(request.name(), "name");
        String mockPath = mockPath(request.mockPath());
        List<String> eventTypes = eventTypes(request.eventTypes());
        String signingVersion = defaulted(request.signingVersion(), "v1");
        boolean enabled = request.enabled() == null || request.enabled();
        DestinationRecord created = destinationRepository.create(new DestinationRecord(
            UUID.randomUUID(),
            name,
            mockPath,
            mockReceiverBaseUrl() + mockPath,
            eventTypes,
            blankToNull(request.secretRef()),
            blankToNull(request.secretVersion()),
            signingVersion,
            enabled,
            now,
            now
        ));
        return DestinationResponse.from(created);
    }

    private String mockReceiverBaseUrl() {
        if (!"self".equalsIgnoreCase(mockReceiverBaseUrl)) {
            return mockReceiverBaseUrl;
        }
        HttpServletRequest request = requestProvider.getIfAvailable();
        if (request == null) {
            throw new BadRequestException("self mock receiver base URL requires an HTTP request");
        }
        return ServletUriComponentsBuilder.fromRequestUri(request)
            .replacePath(null)
            .replaceQuery(null)
            .build()
            .toUriString();
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new BadRequestException(field + " is required");
        }
        return value.trim();
    }

    private static String defaulted(String value, String defaultValue) {
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return value.trim();
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static String mockPath(String value) {
        String path = required(value, "mockPath");
        if (!path.startsWith("/") || path.startsWith("//")
            || path.contains("://") || path.contains("..")
            || path.contains("?") || path.contains("#")) {
            throw new BadRequestException("mockPath must be a local mock receiver path");
        }
        return path;
    }

    private static List<String> eventTypes(List<String> values) {
        if (values == null || values.isEmpty()) {
            throw new BadRequestException("eventTypes is required");
        }
        LinkedHashSet<String> normalized = new LinkedHashSet<>();
        for (String value : values) {
            if (value == null || value.isBlank()) {
                throw new BadRequestException("eventTypes must not contain blank values");
            }
            normalized.add(value.trim());
        }
        return List.copyOf(normalized);
    }

    private static String trimTrailingSlash(String value) {
        String trimmed = required(value, "relayhub.mock-receiver.base-url");
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
