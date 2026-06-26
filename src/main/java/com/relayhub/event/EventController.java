package com.relayhub.event;

import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/events")
class EventController {
    private final EventIntakeService eventIntakeService;
    private final EventQueryService eventQueryService;

    EventController(EventIntakeService eventIntakeService, EventQueryService eventQueryService) {
        this.eventIntakeService = eventIntakeService;
        this.eventQueryService = eventQueryService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    SubmitEventResponse submit(@RequestBody SubmitEventRequest request) {
        return eventIntakeService.submit(request);
    }

    @GetMapping("/{eventId}")
    EventStatusResponse get(@PathVariable UUID eventId) {
        return eventQueryService.getEvent(eventId);
    }
}
