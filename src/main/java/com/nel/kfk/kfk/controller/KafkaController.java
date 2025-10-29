package com.nel.kfk.kfk.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import com.nel.kfk.kfk.model.Message;
import com.nel.kfk.kfk.model.MessageRequest;
import com.nel.kfk.kfk.service.KafkaProducerService;

import java.util.UUID;

@RestController
@RequestMapping("/api/kafka")
public class KafkaController {

    private final KafkaProducerService producerService;

    public KafkaController(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    @PostMapping("/send")
    public ResponseEntity<String> sendMessage(@RequestBody MessageRequest request) {
        String messageId = UUID.randomUUID().toString();
        Message message = new Message(
                messageId,
                request.getContent(),
                request.getSender(),
                request.getTopic());

        producerService.sendMessage(message);

        return ResponseEntity.status(HttpStatus.OK)
                .body("Message sent successfully with ID: " + messageId);
    }

    @PostMapping("/send/{partition}")
    public ResponseEntity<String> sendMessageToPartition(
            @RequestBody MessageRequest request,
            @PathVariable int partition) {

        String messageId = UUID.randomUUID().toString();
        Message message = new Message(
                messageId,
                request.getContent(),
                request.getSender(),
                request.getTopic());

        producerService.sendMessageWithPartition(message, partition);

        return ResponseEntity.status(HttpStatus.OK)
                .body("Message sent to partition " + partition + " with ID: " + messageId);
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Kafka service is running");
    }
        
}