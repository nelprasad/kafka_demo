package com.nel.kfk.kfk.controller;

import org.apache.kafka.common.TopicPartition;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import com.nel.kfk.kfk.service.KafkaPartitionInspector;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/kafka/partitions")
public class PartitionController {

    private final KafkaPartitionInspector inspector;

    public PartitionController(KafkaPartitionInspector inspector) {
        this.inspector = inspector;
    }

    /**
     * Get partition information for a specific topic
     * GET /api/kafka/partitions/{topic}
     */
    @GetMapping("/{topic}")
    public ResponseEntity<?> getTopicPartitions(@PathVariable String topic) {
        try {
            int count = inspector.getPartitionCount(topic);
            Map<Integer, KafkaPartitionInspector.PartitionDetails> details = inspector.getPartitionDetails(topic);

            Map<String, Object> response = new HashMap<>();
            response.put("topic", topic);
            response.put("partitionCount", count);
            response.put("partitions", details);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Get all topics with their partition counts
     * GET /api/kafka/partitions/all
     */
    @GetMapping("/all")
    public ResponseEntity<?> getAllTopics() {
        try {
            Map<String, Integer> topics = inspector.getAllTopicsWithPartitions();

            Map<String, Object> response = new HashMap<>();
            response.put("totalTopics", topics.size());
            response.put("topics", topics);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Get offset information for a specific partition
     * GET /api/kafka/partitions/{topic}/{partition}/offsets
     */
    @GetMapping("/{topic}/{partition}/offsets")
    public ResponseEntity<?> getPartitionOffsets(
            @PathVariable String topic,
            @PathVariable int partition) {
        try {
            KafkaPartitionInspector.PartitionOffsets offsets = inspector.getPartitionOffsets(topic, partition);

            Map<String, Object> response = new HashMap<>();
            response.put("topic", topic);
            response.put("partition", offsets.partition);
            response.put("beginningOffset", offsets.beginning);
            response.put("endOffset", offsets.end);
            response.put("messageCount", offsets.messageCount);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Get offset information for all partitions of a topic
     * GET /api/kafka/partitions/{topic}/offsets
     */
    @GetMapping("/{topic}/offsets")
    public ResponseEntity<?> getAllPartitionOffsets(@PathVariable String topic) {
        try {
            List<KafkaPartitionInspector.PartitionOffsets> offsetsList = inspector.getAllPartitionOffsets(topic);

            Map<String, Object> response = new HashMap<>();
            response.put("topic", topic);
            response.put("partitions", offsetsList);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Get consumer group partition assignments
     * GET /api/kafka/partitions/consumer-group/{groupId}/assignments
     */
    @GetMapping("/consumer-group/{groupId}/assignments")
    public ResponseEntity<?> getConsumerGroupAssignments(@PathVariable String groupId) {
        try {
            Map<String, List<TopicPartition>> assignments = inspector.getConsumerGroupAssignments(groupId);

            Map<String, Object> response = new HashMap<>();
            response.put("groupId", groupId);
            response.put("consumerCount", assignments.size());
            response.put("assignments", assignments);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Get consumer group lag per partition
     * GET /api/kafka/partitions/consumer-group/{groupId}/lag/{topic}
     */
    @GetMapping("/consumer-group/{groupId}/lag/{topic}")
    public ResponseEntity<?> getConsumerGroupLag(
            @PathVariable String groupId,
            @PathVariable String topic) {
        try {
            Map<Integer, Long> lag = inspector.getConsumerGroupLag(groupId, topic);

            long totalLag = lag.values().stream().mapToLong(Long::longValue).sum();

            Map<String, Object> response = new HashMap<>();
            response.put("groupId", groupId);
            response.put("topic", topic);
            response.put("totalLag", totalLag);
            response.put("partitionLag", lag);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Health check endpoint
     * GET /api/kafka/partitions/health
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "service", "Kafka Partition Inspector"));
    }
}