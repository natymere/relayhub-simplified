package com.relayhub.delivery;

import java.util.UUID;

public record ClaimedDelivery(UUID deliveryId, UUID lockToken, long version) {
}
