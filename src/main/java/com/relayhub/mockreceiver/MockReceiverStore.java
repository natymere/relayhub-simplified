package com.relayhub.mockreceiver;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

@Component
public class MockReceiverStore {
    private final CopyOnWriteArrayList<ReceivedWebhook> received = new CopyOnWriteArrayList<>();
    private final AtomicInteger activeRequests = new AtomicInteger();
    private final AtomicInteger maxConcurrentRequests = new AtomicInteger();
    private final ConcurrentHashMap<String, AtomicInteger> requestCounts = new ConcurrentHashMap<>();

    public void enter() {
        int active = activeRequests.incrementAndGet();
        maxConcurrentRequests.accumulateAndGet(active, Math::max);
    }

    public void leave() {
        activeRequests.decrementAndGet();
    }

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
        activeRequests.set(0);
        maxConcurrentRequests.set(0);
        requestCounts.clear();
    }

    public int maxConcurrentRequests() {
        return maxConcurrentRequests.get();
    }

    public int incrementRequestCount(String receiverIdempotencyKey) {
        String key = receiverIdempotencyKey == null ? "<missing>" : receiverIdempotencyKey;
        return requestCounts.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
    }
}
