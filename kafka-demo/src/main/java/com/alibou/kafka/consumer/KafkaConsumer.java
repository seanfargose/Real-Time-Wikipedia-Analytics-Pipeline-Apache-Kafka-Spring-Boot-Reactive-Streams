package com.alibou.kafka.consumer;

import com.alibou.kafka.analytics.AnalyticsService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumer.class);

    private final AnalyticsService analyticsService;

    public KafkaConsumer(AnalyticsService analyticsService) {
        this.analyticsService = analyticsService;
    }

    @KafkaListener(topics = "wikimedia-stream", groupId = "analytics-dashboard")
    public void consumeWikimediaChange(String message) {
        log.debug("Received wikimedia-stream event");
        analyticsService.record(message);
    }
}
