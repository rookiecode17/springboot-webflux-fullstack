package com.raven.datafeed.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

@Configuration
public class MessageQueueConfig {

    @Bean
    public BlockingQueue<String> messageQueue() {
        return new LinkedBlockingQueue<>(1000); // 容量限制可调
    }
}
