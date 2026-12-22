package it.polimi.nsds.kafka.mc.lab1.ex3;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

/**
 * Exercise 3 in the shape of the course evaluation skeleton: ONE file, a main that reads "stage" and "group id"
 * from the arguments, and one private static class per component with a constructor and an execute() method.
 * Consumer2 is the same logic as Consumer2.java of this package.
 *
 * Group number: 32
 *
 * NOTE: the request
 * C2 must guarantee exactly-once semantics: each input message is delivered to the output topic once and only once.
 *
 * NOTE: how
 * C2 does two writes for every batch: the records on the output topic and the offset of the input topic.
 * Both go in ONE transaction of its producer, so either both happen or none of them does.
 *
 * NOTE: What happens if one consumer fails?
 * If it crashes before commitTransaction(), the transaction is aborted: its output records stay in the log marked
 * as aborted, invisible to read_committed readers, and the offsets do not advance. The restarted instance, or
 * another one of the group, reads the same batch again. Nothing is lost and nothing is duplicated.
 *
 * NOTE: What happens if you start multiple consumers?
 * It works as in exercise 2: same group id, the partitions are split among the instances. Each instance needs its
 * own transactional id, which is why it is generated at random.
 *
 * Program arguments: stage and group id
 *   1 groupA   starts Consumer1
 *   2 groupB   starts Consumer2 (can be started several times)
 */
public class ConsumersPrettified {
    public static void main(String[] args) {
        String serverAddr = "localhost:9092";
        int stage = Integer.parseInt(args[0]);
        String groupId = args[1];
        switch (stage) {
            case 1:
                new Consumer1(serverAddr, groupId).execute();
                break;
            case 2:
                new Consumer2(serverAddr, groupId).execute();
                break;
            default:
                System.err.println("Wrong stage");
        }
    }

    /**
     * C1: unchanged from exercise 1. It prints every record of the input topic and commits with the timer.
     */
    private static class Consumer1 {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inputTopic = "topicLab1Ex1";

        public Consumer1(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(true));
            consumerProps.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, String.valueOf(15000));
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            while (true) {
                final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, String> record : records) {
                    System.out.println("Consumer group: " + consumerGroupId +
                            "\tPartition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + record.key() +
                            "\tValue: " + record.value()
                    );
                }
            }
        }
    }

    /**
     * C2 with exactly-once semantics: lowers the case of each value and writes it on the output topic,
     * with the output records and the input offsets in the same transaction.
     */
    private static class Consumer2 {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inputTopic = "topicLab1Ex1";
        private static final String outputTopic = "lowercaseTopic";

        // NOTE: random, so that every running instance has its own transactional id
        private static final String producerTransactionalId = UUID.randomUUID().toString();

        public Consumer2(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            // NOTE: the timer is off: the offset is saved by the producer, inside the transaction
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));
            // NOTE: skip the records of aborted transactions; whoever reads the output topic must set it too
            consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            // NOTE: these two properties make the producer transactional
            producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, producerTransactionalId);
            producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(true));

            final KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);
            // NOTE: once, before any other transactional call
            producer.initTransactions();

            while (true) {
                final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));

                // NOTE: one transaction for each batch returned by poll
                producer.beginTransaction();
                for (final ConsumerRecord<String, String> record : records) {
                    final String key = record.key();
                    final String newValue = record.value().toLowerCase();
                    System.out.println("Consumer group: " + consumerGroupId +
                            "\tPartition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + key +
                            "\tValue: " + record.value() +
                            "\tValue to lowercase: " + newValue
                    );
                    // Write 1: the record on the output topic, still part of the open transaction
                    producer.send(new ProducerRecord<>(outputTopic, key, newValue));
                }

                /*
                 * What commitSync() would have saved, computed by hand because the offsets must go through the
                 * producer: for each partition of the batch, the offset of its last record + 1.
                 * It depends on the batch, not on the single record, so it is built once, after the for.
                 */
                final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
                for (final TopicPartition partition : records.partitions()) {
                    final List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);
                    final long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                    map.put(partition, new OffsetAndMetadata(lastOffset + 1));
                }

                // Write 2: the offsets, added to the same transaction
                producer.sendOffsetsToTransaction(map, consumer.groupMetadata());
                // Both writes become definitive together
                producer.commitTransaction();
                System.out.println("[C2]: Transaction committed!");
            }
        }
    }
}
