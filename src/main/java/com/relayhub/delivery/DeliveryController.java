package com.relayhub.delivery;

import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/deliveries")
class DeliveryController {
    private final DeliveryQueryService deliveryQueryService;

    DeliveryController(DeliveryQueryService deliveryQueryService) {
        this.deliveryQueryService = deliveryQueryService;
    }

    @GetMapping("/{deliveryId}")
    DeliveryStatusResponse get(@PathVariable UUID deliveryId) {
        return deliveryQueryService.getDelivery(deliveryId);
    }
}
