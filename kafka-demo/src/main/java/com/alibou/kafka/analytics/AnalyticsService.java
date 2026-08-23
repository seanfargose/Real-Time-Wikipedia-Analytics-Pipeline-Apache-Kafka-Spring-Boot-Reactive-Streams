package com.alibou.kafka.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Service
public class AnalyticsService {

    private static final int MAX_RECENT_EVENTS = 40;

    private final ObjectMapper objectMapper;
    private final Counter receivedEvents;
    private final LongAdder totalEvents = new LongAdder();
    private final Map<String, LongAdder> eventsByWiki = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> eventsByType = new ConcurrentHashMap<>();
    private final Deque<Change> recentEvents = new ArrayDeque<>();

    public AnalyticsService(ObjectMapper objectMapper, MeterRegistry meterRegistry) {
        this.objectMapper = objectMapper;
        this.receivedEvents = meterRegistry.counter("wikimedia.events.received");
    }

    public void record(String payload) {
        try {
            JsonNode event = objectMapper.readTree(payload);
            String wiki = event.path("server_name").asText("unknown");
            String type = event.path("type").asText("unknown");
            String title = event.path("title").asText("Untitled");
            String user = event.path("user").asText("Unknown user");
            String url = event.path("title_url").asText("");
            Instant timestamp = Instant.ofEpochSecond(event.path("timestamp").asLong(0));

            totalEvents.increment();
            receivedEvents.increment();
            eventsByWiki.computeIfAbsent(wiki, ignored -> new LongAdder()).increment();
            eventsByType.computeIfAbsent(type, ignored -> new LongAdder()).increment();

            synchronized (recentEvents) {
                recentEvents.addFirst(new Change(wiki, type, title, user, url, timestamp));
                while (recentEvents.size() > MAX_RECENT_EVENTS) {
                    recentEvents.removeLast();
                }
            }
        } catch (Exception ignored) {
            // Ignore malformed records so one bad event cannot stop the Kafka listener.
        }
    }

    public Snapshot snapshot() {
        List<RankedValue> wikis = rank(eventsByWiki);
        List<RankedValue> types = rank(eventsByType);
        List<Change> changes;
        synchronized (recentEvents) {
            changes = new ArrayList<>(recentEvents);
        }
        return new Snapshot(totalEvents.sum(), wikis, types, changes);
    }

    private List<RankedValue> rank(Map<String, LongAdder> values) {
        return values.entrySet().stream()
                .map(entry -> new RankedValue(entry.getKey(), entry.getValue().sum()))
                .sorted(Comparator.comparingLong(RankedValue::count).reversed())
                .limit(8)
                .toList();
    }

    public record Snapshot(long totalEvents, List<RankedValue> topWikis, List<RankedValue> eventTypes,
                           List<Change> recentEvents) {
    }

    public record RankedValue(String name, long count) {
    }

    public record Change(String wiki, String type, String title, String user, String url, Instant timestamp) {
    }
}