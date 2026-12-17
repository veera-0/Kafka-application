package com.kafka.kafka_application.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.kafka.kafka_application.service.KafkaProducerService;

@RestController
public class KafkaController {
	
	@Autowired
	private KafkaProducerService kafkaProducer;

    @PostMapping("/send")
    public String send(@RequestBody String message) {
        
    	kafkaProducer.sendProducerEventv2(message);
    	
        return "Submitted: " + message;
    }

}
