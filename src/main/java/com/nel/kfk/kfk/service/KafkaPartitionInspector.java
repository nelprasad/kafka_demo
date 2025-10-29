package com.nel.kfk.kfk.service;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ExecutionException;

@Service
public class KafkaPartitionInspector {

    private static final Logger logger = LoggerFactory.getLogger(KafkaPartitionInspector.class);
    private final AdminClient adminClient;

    public KafkaPartitionInspector(KafkaAdmin kafkaAdmin) {
        this.adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }

    /**
     * Get partition count for a specific topic
     */
    public int getPartitionCount(String topicName) throws ExecutionException, InterruptedException {
        DescribeTopicsResult result = adminClient.describeTopics(Collections.singleton(topicName));
        TopicDescription description = result.topicNameValues().get(topicName).get();
        int count = description.partitions().size();
        logger.info("Topic '{}' has {} partitions", topicName, count);
        return count;
    }

    /**
     * Get detailed partition information
     */
    public Map<Integer, PartitionDetails> getPartitionDetails(String topicName)
            throws ExecutionException, InterruptedException {

        DescribeTopicsResult result = adminClient.describeTopics(Collections.singleton(topicName));
        TopicDescription description = result.topicNameValues().get(topicName).get();

        Map<Integer, PartitionDetails> partitionMap = new HashMap<>();

        for (TopicPartitionInfo partition : description.partitions()) {
            PartitionDetails details = new PartitionDetails(
                    partition.partition(),
                    partition.leader() != null ? partition.leader().id() : -1,
                    partition.replicas().size(),
                    partition.isr().size());
            partitionMap.put(partition.partition(), details);

            logger.info("Partition {}: Leader={}, Replicas={}, ISR={}",
                    partition.partition(),
                    details.leader,
                    details.replicas,
                    details.isr);
        }

        return partitionMap;
    }

    /**
     * List all topics with their partition counts
     */
    public Map<String, Integer> getAllTopicsWithPartitions()
            throws ExecutionException, InterruptedException {

        ListTopicsResult listTopics = adminClient.listTopics();
        Set<String> topicNames = listTopics.names().get();

        Map<String, Integer> topicPartitionMap = new HashMap<>();

        for (String topicName : topicNames) {
            int partitionCount = getPartitionCount(topicName);
            topicPartitionMap.put(topicName, partitionCount);
        }

        logger.info("Found {} topics", topicPartitionMap.size());
        return topicPartitionMap;
    }

    /**
     * Get consumer group partition assignments
     */
    public Map<String, List<TopicPartition>> getConsumerGroupAssignments(String groupId)
            throws ExecutionException, InterruptedException {

        DescribeConsumerGroupsResult result = adminClient.describeConsumerGroups(
                Collections.singleton(groupId));

        ConsumerGroupDescription description = result.describedGroups().get(groupId).get();
        Map<String, List<TopicPartition>> assignments = new HashMap<>();

        for (MemberDescription member : description.members()) {
            String memberId = member.consumerId();
            List<TopicPartition> partitions = new ArrayList<>();

            member.assignment().topicPartitions().forEach(tp -> {
                partitions.add(tp);
                logger.info("Consumer {} assigned to partition {} of topic {}",
                        memberId, tp.partition(), tp.topic());
            });

            assignments.put(memberId, partitions);
        }

        return assignments;
    }

    /**
     * Get partition offsets (beginning, end, message count)
     */
    public PartitionOffsets getPartitionOffsets(String topicName, int partition)
            throws ExecutionException, InterruptedException {

        TopicPartition topicPartition = new TopicPartition(topicName, partition);

        // Get beginning offset
        Map<TopicPartition, OffsetSpec> beginningRequest = Map.of(
                topicPartition, OffsetSpec.earliest());
        long beginningOffset = adminClient.listOffsets(beginningRequest)
                .partitionResult(topicPartition).get().offset();

        // Get end offset
        Map<TopicPartition, OffsetSpec> endRequest = Map.of(
                topicPartition, OffsetSpec.latest());
        long endOffset = adminClient.listOffsets(endRequest)
                .partitionResult(topicPartition).get().offset();

        long messageCount = endOffset - beginningOffset;

        logger.info("Partition {}: Beginning={}, End={}, Messages={}",
                partition, beginningOffset, endOffset, messageCount);

        return new PartitionOffsets(partition, beginningOffset, endOffset, messageCount);
    }

    /**
     * Get all partition offsets for a topic
     */
    public List<PartitionOffsets> getAllPartitionOffsets(String topicName)
            throws ExecutionException, InterruptedException {

        int partitionCount = getPartitionCount(topicName);
        List<PartitionOffsets> offsetsList = new ArrayList<>();

        for (int i = 0; i < partitionCount; i++) {
            PartitionOffsets offsets = getPartitionOffsets(topicName, i);
            offsetsList.add(offsets);
        }

        return offsetsList;
    }

    /**
     * Get consumer group lag per partition
     */
    public Map<Integer, Long> getConsumerGroupLag(String groupId, String topicName)
            throws ExecutionException, InterruptedException {

        Map<TopicPartition, OffsetAndMetadata> offsets = adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get();

        Map<Integer, Long> lagMap = new HashMap<>();

        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
            TopicPartition tp = entry.getKey();

            if (tp.topic().equals(topicName)) {
                long currentOffset = entry.getValue().offset();

                // Get end offset
                Map<TopicPartition, OffsetSpec> endRequest = Map.of(tp, OffsetSpec.latest());
                long endOffset = adminClient.listOffsets(endRequest)
                        .partitionResult(tp).get().offset();

                long lag = endOffset - currentOffset;
                lagMap.put(tp.partition(), lag);

                logger.info("Partition {}: Current offset={}, End offset={}, Lag={}",
                        tp.partition(), currentOffset, endOffset, lag);
            }
        }

        return lagMap;
    }

    // Helper classes
    public static class PartitionDetails {
        public final int partition;
        public final int leader;
        public final int replicas;
        public final int isr;

        public PartitionDetails(int partition, int leader, int replicas, int isr) {
            this.partition = partition;
            this.leader = leader;
            this.replicas = replicas;
            this.isr = isr;
        }
    }

    public static class PartitionOffsets {
        public final int partition;
        public final long beginning;
        public final long end;
        public final long messageCount;

        public PartitionOffsets(int partition, long beginning, long end, long messageCount) {
            this.partition = partition;
            this.beginning = beginning;
            this.end = end;
            this.messageCount = messageCount;
        }
    }
}