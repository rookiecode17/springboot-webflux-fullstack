package com.raven.datafeed.controller;

import com.raven.datafeed.consumer.DataFeedConsumer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;


import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class DataController {


    private final DataFeedConsumer consumer;
    private final BlockingQueue<String> messageQueue;
    private FluxSink<String> currentSink;


    @GetMapping(value = "/data", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamData() {
        return Flux.create(sink -> {
            this.currentSink = sink;

            ExecutorService executor = Executors.newSingleThreadExecutor();
            Future<?> task = executor.submit(() -> {
                try {
                    while (!Thread.currentThread().isInterrupted()) {
                        String msg = messageQueue.take();
                        sink.next(msg);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt(); // 恢复中断状态
                } catch (Exception e) {
                    sink.error(e);
                }
            });

            sink.onCancel(() -> {
                task.cancel(true); // 中断线程
                executor.shutdownNow();
                System.out.println("❌ SSE connection closed, thread stopped.");
            });
        }, FluxSink.OverflowStrategy.BUFFER);
    }



    @GetMapping("/start")
    public ResponseEntity<String> start() {
        consumer.start();
        return ResponseEntity.ok("✅ Stream started");
    }


    @GetMapping("/stop")
    public ResponseEntity<String> stop() {
        consumer.stop();
        if (currentSink != null) {
            currentSink.complete();
            currentSink = null;
        }

        return ResponseEntity.ok("🛑 Stream stopped");
    }


}
