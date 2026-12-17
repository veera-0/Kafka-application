package com.kafka.kafka_application.service;

public interface KafkaProducerService {

	public void sendProducerEvent(String message);
	void sendProducerEventv2(String message);
}
