package it.polimi.nsds.kafka.mc.eval24;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;

// Group number: 32

// Number of partitions for inputTopic (min, max):
/*
 * Min 1, no max.
 * Consumer1 is a single instance, so it reads all the partitions anyway. Consumer2 keeps a sum and a
 * counter for each key, and messages with the same key always go to the same partition, so more
 * partitions don't break it. More partitions are usefull only to run more instances of Consumer2.
 */
// Number of partitions for outputTopic1 (min, max):
/*
 * Min 1, no max. Nobody reads it in this exercise, so there are no constraints. Anyway the key is
 * always "sum", so all the records end in the same partition and more than one is not really used.
 */
// Number of partitions for outputTopic2 (min, max):
/*
 * Min 1, no max, same reason: no consumer depends on it. Here the keys are different, so with more
 * partitions the results are spread, and the results of a key stay in order in its partition.
 */

// Number of instances of Consumer1 (and groupId of each instance) (min, max):
/*
 * Min 1, max 1, in a consumer group used only by it (for example "c1Group").
 * The window is on all the messages of inputTopic, so one instance needs to receive all of them.
 * With two instances in the same group the partitions would be split and each one would sum only
 * its part. Two instances in two different groups would both receive everything and write every
 * sum twice.
 */
// Number of instances of Consumer2 (and groupId of each instance) (min, max):
/*
 * Min 1, max equal to the number of partitions of inputTopic. All the instances are in the same
 * group (for example "c2Group"), and it must be different from the group of Consumer1.
 * The text doesnt ask that one instance sees all the messages. It only needs all the messages of
 * a key, and a key is always in the same partition, so it is always read by the same instance.
 * With more instances we have more throughput.
 */

// Please, specify below any relation between the number of partitions for the topics
// and the number of instances of each Consumer
/*
 * Instances of Consumer2 <= partitions of inputTopic. An instance more than the partitions gets
 * no partition and does nothing.
 * Consumer1 is always 1, for any number of partitions of inputTopic.
 * The partitions of outputTopic1 and outputTopic2 have no relation with the number of instances.
 */

public class Consumers32_eval24 {
    public static void main(String[] args) {
        String serverAddr = "localhost:9092";
        int consumerId = Integer.valueOf(args[0]);
        String groupId = args[1];
        if (consumerId == 1) {
            Consumer1 consumer = new Consumer1(serverAddr, groupId);
            consumer.execute();
        } else if (consumerId == 2) {
            Consumer2 consumer = new Consumer2(serverAddr, groupId);
            consumer.execute();
        }
    }

    private static class Consumer1 {
        private final String serverAddr;
        private final String consumerGroupId;
        private static final String producerTransactionalId = "forwarderTransactionalId";

        private static final String inputTopic = "inputTopic";
        private static final String outputTopic = "outputTopic1";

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
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));
            // NOTE: a group with no saved offset yet starts from the beginning: without this, a crash before the first window closes loses its messages
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());
            producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, producerTransactionalId);
            producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(true));

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);

            producer.initTransactions();
            int totalSum = 0;
            // NOTE: how many messages are in the current window: the window is counted here, a poll is not a window
            int windowCount = 0;
            // NOTE: map moved here, before the while: the 10 messages of a window can arrive in different polls
            final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                // NOTE: beginTransaction removed from here: the transaction starts only when a window is full (see below)
                for (final ConsumerRecord<String, Integer> record : records) {
                    System.out.println("Partition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + record.key() +
                            "\tValue: " + record.value()
                    );
                    totalSum += record.value();
                    // NOTE: count the message and remember its offset, record by record (Hints slide: topic(), partition(), TopicPartition)
                    windowCount++;
                    //Compute what commitSync() would've saved
                    map.put(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1));

                    // NOTE: everything below moved inside the for and inside this if: it runs at the 10th message, not at every poll
                    if (windowCount == 10) {
                        producer.beginTransaction();
                        //ONLY WHEN we've processed ALL the 10 records, we send the total sum to the output topic and commit the transaction
                        producer.send(new ProducerRecord<>(outputTopic, "sum", totalSum));
                        producer.sendOffsetsToTransaction(map, consumer.groupMetadata());
                        producer.commitTransaction();
                        //Consequently, prepare for next iteration:
                        totalSum = 0;
                        // NOTE: also the counter and the offsets restart with the new window
                        windowCount = 0;
                        map.clear();
                    }
                }
            }
        }
    }

    private static class Consumer2 {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inputTopic = "inputTopic";
        private static final String outputTopic = "outputTopic2";

        public Consumer2(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
            consumerProps.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, String.valueOf(15000));
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()); //default de-serializer for strings
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()); //default string serializer offered by Kafka's Java API
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);

            Map<String, Integer> sumPerKey = new HashMap<>();
            Map<String, Integer> perKeyMessagesCounter = new HashMap<>();

            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, Integer> record : records) {
                    //Save the message and update the counter for each message
                    sumPerKey.put(record.key(), sumPerKey.getOrDefault(record.key(), 0) + record.value());
                    perKeyMessagesCounter.put(record.key(), perKeyMessagesCounter.getOrDefault(record.key(), 0) + 1);
                    System.out.println("Partition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + record.key() +
                            "\tValue: " + record.value() +
                            "\tCounter: " + perKeyMessagesCounter.get(record.key())
                    );
                    //Send the message to the output topic only if it is the 10th message for that key
                    if (perKeyMessagesCounter.get(record.key()) == 10) {
                        producer.send(new ProducerRecord<>(outputTopic, record.key(), sumPerKey.get(record.key())));
                        //Reset the counter for that key
                        perKeyMessagesCounter.put(record.key(), 0);
                        // NOTE: reset the sum of that key too, otherwise the next window starts from the old sum
                        sumPerKey.put(record.key(), 0);
                    }
                }
            }
        }
    }
}