package com.nel.kfk.kfk.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.nel.kfk.kfk.model.Message;

@Service
public class KafkaConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);

    @KafkaListener(topics = "demo-topic", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(@Payload Message message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {

        logger.info("Consumed message from topic: {}, partition: {}, offset: {}, key: {}",
                topic, partition, offset, key);
        logger.info("Message content: {}", message);
        
        processMessage(message);
    }

    private void processMessage(Message message) {        
        logger.info("Processing message with ID: {} from sender: {}",
                message.getId(), message.getSender());
    }

    
    @KafkaListener(topics = { "demo-topic", "t1", "t2", "t3", "t3" }, groupId = "multi-topic-group")
    public void consumeMultipleTopics(@Payload Message message) {
        logger.info("Multi-topic consumer received: {}", message);
    }

    
    @KafkaListener(topics = "demo-topic", groupId = "custom-group", containerFactory = "kafkaListenerContainerFactory")
    public void consumeWithCustomFactory(@Payload Message message) {
        logger.info("Custom factory consumer received: {}", message);
    }

}