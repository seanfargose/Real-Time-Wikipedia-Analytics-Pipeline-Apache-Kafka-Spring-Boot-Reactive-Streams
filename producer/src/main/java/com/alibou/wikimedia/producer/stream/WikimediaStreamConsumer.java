package com.alibou.wikimedia.producer.stream;

import com.alibou.wikimedia.producer.producer.WikimediaProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;

@Service
public class WikimediaStreamConsumer {

    private static final Logger log = LoggerFactory.getLogger(WikimediaStreamConsumer.class);

    private final WebClient webClient;
    private final WikimediaProducer producer;

    public WikimediaStreamConsumer(WebClient.Builder webClientBuilder, WikimediaProducer producer) {
        this.webClient = webClientBuilder
                .baseUrl("https://stream.wikimedia.org/v2")
                .build();
        this.producer = producer;
    }

    public void consumeStreamAndPublish() {
        log.info("Connecting to Wikimedia recent-changes stream...");
        webClient.get()
                .uri("/stream/recentchange")
                .retrieve()
                .bodyToFlux(String.class)
                .doOnSubscribe(sub -> log.info("Subscribed to Wikimedia stream"))
                .doOnNext(msg -> log.debug("Received raw event: {}", msg))
                .doOnError(err -> log.error("Wikimedia stream failed: {}", err.getMessage(), err))
                .doOnComplete(() -> log.warn("Wikimedia stream completed (this shouldn't normally happen)"))
                .subscribe(producer::sendMessage);
    }
}
