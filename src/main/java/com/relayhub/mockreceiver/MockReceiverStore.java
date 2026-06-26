package com.relayhub.mockreceiver;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.stereotype.Component;

@Component
public class MockReceiverStore {
    private final CopyOnWriteArrayList<ReceivedWebhook> received = new CopyOnWriteArrayList<>();

    public void record(ReceivedWebhook webhook) {
        received.add(webhook);
    }

    public List<ReceivedWebhook> all() {
        return List.copyOf(received);
    }

    public List<ReceivedWebhook> findByIdempotencyKey(String receiverIdempotencyKey) {
        List<ReceivedWebhook> matches = new ArrayList<>();
        for (ReceivedWebhook webhook : received) {
            if (receiverIdempotencyKey.equals(webhook.receiverIdempotencyKey())) {
                matches.add(webhook);
            }
        }
        return matches;
    }

    public void clear() {
        received.clear();
    }
}
