package com.kafka.kafka_application.service;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.kafka.kafka_application.config.ProducerConfig;

@Service
public class KafkaProducerServiceImpl implements KafkaProducerService{
	
	private static final Logger log = LoggerFactory.getLogger(KafkaProducerServiceImpl.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    
    Producer<String, String> producer;

    public KafkaProducerServiceImpl(KafkaTemplate<String, String> kafkaTemplate, Producer<String, String> producer) {
        this.kafkaTemplate = kafkaTemplate;
        this.producer = producer;
    }

    @Override
    public void sendProducerEvent(String message) {
        try {
            kafkaTemplate.send("test-topic", message).whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Failed to send message to test-topic", ex);
                } else {
                    log.info("Sent to partition {} at offset {}",
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                }
            });
        } catch (Exception ex) {
            log.error("Could not start sending message to test-topic", ex);
        }
    }

    @Override
    public void sendProducerEventv2(String message) {
    	
        ProducerRecord<String, String> record =
                new ProducerRecord<>("test-topic", "user-1", message);

        producer.send(record, (metadata, ex) -> {
            if (ex != null) {
                log.error("Failed to send message", ex);
            } else {
                log.info("Sent to partition {} at offset {}",
                        metadata.partition(), metadata.offset());
            }
        });
    }      
}
