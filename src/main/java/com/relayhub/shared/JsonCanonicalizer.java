package com.relayhub.shared;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.NullNode;
import tools.jackson.databind.node.ObjectNode;

@Component
public class JsonCanonicalizer {
    private final ObjectMapper mapper;

    public JsonCanonicalizer(ObjectMapper objectMapper) {
        this.mapper = objectMapper;
    }

    public String canonicalJson(JsonNode node) {
        try {
            return mapper.writeValueAsString(normalize(node == null ? NullNode.getInstance() : node));
        } catch (JacksonException exception) {
            throw new BadRequestException("request JSON could not be canonicalized");
        }
    }

    public String requestHash(String eventType, JsonNode payload) {
        ObjectNode request = mapper.createObjectNode();
        request.put("eventType", eventType);
        request.set("payload", normalize(payload == null ? NullNode.getInstance() : payload));
        return sha256Hex(canonicalJson(request));
    }

    public String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    private JsonNode normalize(JsonNode node) {
        if (node == null || node.isNull() || node.isValueNode()) {
            return node == null ? NullNode.getInstance() : node;
        }
        if (node.isArray()) {
            ArrayNode array = mapper.createArrayNode();
            node.forEach(child -> array.add(normalize(child)));
            return array;
        }
        if (node.isObject()) {
            ObjectNode object = mapper.createObjectNode();
            List<String> fields = new ArrayList<>();
            fields.addAll(node.propertyNames());
            fields.stream()
                .sorted(Comparator.naturalOrder())
                .forEach(field -> object.set(field, normalize(node.get(field))));
            return object;
        }
        return node;
    }
}
