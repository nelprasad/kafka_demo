package com.nel.kfk.kfk.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.nel.kfk.kfk.model.Message;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaProducerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerService.class);
    private static final String TOPIC = "demo-topic";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaProducerService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(Message message) {
        logger.info("Sending message: {}", message);

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(message.getTopic(), message.getId(), message);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Message sent successfully: [{}] with offset=[{}]",
                        message.getId(),
                        result.getRecordMetadata().offset());
            } else {
                logger.error("Failed to send message: [{}] due to: {}",
                        message.getId(),
                        ex.getMessage());
            }
        });
    }

    public void sendMessageWithPartition(Message message, int partition) {
        logger.info("Sending message to partition {}: {}", partition, message);

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(TOPIC, partition, message.getId(),
                message);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Message sent to partition {}: [{}] with offset=[{}]",
                        result.getRecordMetadata().partition(),
                        message.getId(),
                        result.getRecordMetadata().offset());
            } else {
                logger.error("Failed to send message: [{}] due to: {}",
                        message.getId(),
                        ex.getMessage());
            }
        });
    }
}