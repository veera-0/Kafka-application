package com.kafka.kafka_application.service;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class PlainMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(PlainMessageConsumer.class);

    private final KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
            ConsumerConfig.GROUP_ID_CONFIG, "plain-demo-group",
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));

    private final Thread worker = new Thread(this::poll, "plain-consumer");

    @PostConstruct
    public void start() {
        worker.start();
    }

    private void poll() {
        try {
            consumer.subscribe(List.of("test-topic"));
            while (true) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(60))) {
                    log.info("Received key={} value={} partition={} offset={}",
                            record.key(), record.value(), record.partition(), record.offset());
                }
            }
        } catch (WakeupException ex) {
            log.info("Consumer shutting down");
        } catch (Exception ex) {
            log.error("Consumer stopped because of an error", ex);
        } finally {
            consumer.close();
        }
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        consumer.wakeup();
        worker.join();
    }
}