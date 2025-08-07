package com.raven.datafeed.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

import java.util.concurrent.BlockingQueue;

@Service
@Slf4j
@RequiredArgsConstructor
public class DataFeedConsumer {

    private final WebClient webClient = WebClient.create("https://stream.wikimedia.org/v2");

    private final BlockingQueue<String> messageQueue;

    private FluxSink<String> currentSink;

    private Disposable subscription;

    public void start() {
        if (subscription == null || subscription.isDisposed()) {
            subscription = webClient.get()
                    .uri("/stream/recentchange")
                    .retrieve()
                    .bodyToFlux(String.class)
                    .doOnSubscribe(s -> log.info("🌐 WebClient started"))
                    .doOnNext(msg -> {
                        if (!messageQueue.offer(msg)) {
                            log.warn("⚠️ queue is full, dropped message");
                        }
                    })
                    .doFinally(signal -> log.info("🛑 WebClient stopped"))
                    .subscribe();
        }
    }

    public void stop() {
        if (subscription != null && !subscription.isDisposed()) {
            subscription.dispose();
            subscription = null;
        }

    }
}
