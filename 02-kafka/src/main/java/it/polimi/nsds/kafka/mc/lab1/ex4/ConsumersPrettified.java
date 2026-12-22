package it.polimi.nsds.kafka.mc.lab1.ex4;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerSerializer;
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
 * Exercise 4 in the shape of the course evaluation skeleton: ONE file, a main that reads "stage" and "group id"
 * from the arguments, and one private static class per component with a constructor and an execute() method.
 * Consumer2 is the same logic as Consumer2.java of this package.
 *
 * Group number: 32
 *
 * NOTE: the request
 * C2 stores and forwards the overall number of messages received for each key.
 *
 * NOTE: how
 * Exercise 3 plus a map key -> count kept in memory. For each record C2 increments the count of its key and
 * forwards (key, count) inside the transaction.
 *
 * NOTE: Single instance: what happens in the case of failure? Does it guarantee exactly-once semantics?
 * The forwarding is still transactional: no record is lost or forwarded twice. The map is NOT part of the
 * transaction, it lives in memory. After a crash the offsets say "already consumed" but the counts are gone,
 * so the restarted instance counts from 1 again. The implementation does NOT guarantee exactly-once semantics.
 * Fix: keep the counts in a compacted Kafka topic (latest count for each key), updated in the same transaction
 * and read back at start-up.
 *
 * NOTE: How do the answers change in the case of multiple instances?
 * Each instance has its own map. Records with the same key are in the same partition, so they reach the same
 * instance: the counts are correct as long as the assignment of partitions does not change. After a rebalance
 * (an instance fails, or a new one joins) a key moves to an instance whose map has never seen it: its history
 * is split between two maps and the count restarts.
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
     * C2: counts the records received for each key and forwards (key, count).
     * The forwarding is transactional as in exercise 3; the count map is in memory and is not protected.
     */
    private static class Consumer2 {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inputTopic = "topicLab1Ex1";
        private static final String outputTopic = "countTopic";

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
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));
            consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            // NOTE: the value sent is the count, an Integer: serializer and producer type change together
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());
            producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, producerTransactionalId);
            producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(true));

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);
            producer.initTransactions();

            /*
             * NOTE: the state of C2. It lives in the memory of this program, outside Kafka: no transaction
             * protects it. After a crash the offsets are safe, but this map is empty again and the counts
             * restart from 1. Declared before the while: inside it, it would be emptied at every poll.
             */
            final Map<String, Integer> countPerKey = new HashMap<>();

            while (true) {
                final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));

                producer.beginTransaction();
                for (final ConsumerRecord<String, String> record : records) {
                    final String key = record.key();
                    // 1 if the key is new, otherwise the old count + 1; merge returns the updated value
                    final int count = countPerKey.merge(key, 1, Integer::sum);
                    System.out.println("Consumer group: " + consumerGroupId +
                            "\tPartition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + key +
                            "\tCount: " + count
                    );
                    // Write 1: the updated count on the output topic, with the same key
                    producer.send(new ProducerRecord<>(outputTopic, key, count));
                }

                /*
                 * What commitSync() would have saved, computed by hand because the offsets must go through the
                 * producer: for each partition of the batch, the offset of its last record + 1.
                 */
                final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
                for (final TopicPartition partition : records.partitions()) {
                    final List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);
                    final long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                    map.put(partition, new OffsetAndMetadata(lastOffset + 1));
                }

                // Write 2: the offsets, added to the same transaction
                producer.sendOffsetsToTransaction(map, consumer.groupMetadata());
                producer.commitTransaction();
                System.out.println("[C2]: Transaction committed!");
            }
        }
    }
}
