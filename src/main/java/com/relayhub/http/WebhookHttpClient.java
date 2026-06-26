package com.relayhub.http;

import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class WebhookHttpClient {
    public static final String IDEMPOTENCY_HEADER = "RelayHub-Receiver-Idempotency-Key";
    public static final String SIGNING_VERSION_HEADER = "RelayHub-Signing-Version";

    private final RestClient restClient;

    public WebhookHttpClient(RestClient.Builder builder) {
        this.restClient = builder.build();
    }

    public WebhookDeliveryResult deliver(WebhookDeliveryRequest request) {
        return restClient.post()
            .uri(request.destinationUrl())
            .contentType(MediaType.APPLICATION_JSON)
            .header(IDEMPOTENCY_HEADER, request.receiverIdempotencyKey())
            .header(SIGNING_VERSION_HEADER, request.signingVersion())
            .body(request.payload())
            .exchange((clientRequest, response) -> new WebhookDeliveryResult(
                response.getStatusCode().value(),
                response.getStatusCode().is2xxSuccessful()
            ));
    }
}
