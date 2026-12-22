package it.polimi.nsds.kafka.mc.lab2;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.Future;


// Group number: 32

// Is it possible to have more than one partition for topics "sensors1" and "sensors2"?
/*
 * Yes. The Merger only needs the last value of each key. Messages with the same key always go to the
 * same partition and are read in order there, so the last value is still the right one, and we don't
 * need any order between different keys.
 * More partitions are useful only if we also add Merger instances in the same consumer group: with a
 * single Merger they would not increase the throughput.
 */

// Is there any relation between the number of partitions in "sensors1" and "sensors2"?
/*
 * With a single Merger no, they are independent topics and it consumes all the partitions of both.
 * With more Merger instances they must have the same number of partitions. In that case a key is in
 * the same partition number in both topics, and that partition of both topics goes to the same
 * instance (hints of the text), so one instance sees both values of the key.
 * With different numbers the two values of a key could reach two different instances and the sum
 * would be wrong.
 */

// Is it possible to have more than one instance of Merger?
/*
 * Yes, but only if sensors1 and sensors2 have the same number of partitions (see above). The messages
 * are split across the instances by partition, so all the messages of a key reach the same instance
 * and the sum is still correct.
 * More instances than partitions are useless, the extra ones get nothing.
 * The two maps are in memory: if an instance fails, the one that takes its partitions starts from 0
 * for those keys.
 */
// If so, what is the relation between their group id?
/*
 * The same group id for all the instances, so every input message is evaluated by only one of them.
 * With different group ids each instance would get all the messages and "merged" would contain every
 * sum once per group.
 */

// Is it possible to have more than one partition for topic "merged"?
/*
 * Yes. The Validator has no state, it forwards every message alone, so it does not matter in which
 * partition a message is. The key is the same of the input message, so the order per key is kept.
 * As before, to have better performance we need more Validator instances in the same consumer group,
 * at most one per partition of "merged".
 */

// Is it possible to have more than one instance of Validator?
/*
 * Yes, up to the number of partitions of "merged". Every instance needs its own transactional id
 * (we use a random UUID).
 */
// If so, what is the relation between their group id?
/*
 * The same group id, otherwise each message would be forwarded once per group to output1 and output2.
 */

public class Consumers32 {
    public static void main(String[] args) {
        String serverAddr = "localhost:9092";
        int stage = Integer.parseInt(args[0]);
        String groupId = args[1];


        switch (stage) {
            case 1:
                new Merger(serverAddr, groupId).execute();
                break;
            case 2:
                new Validator(serverAddr, groupId).execute();
                break;
            case 3:
                System.err.println("Wrong stage");
        }
    }

    private static class Merger {
        private final String serverAddr;
        private final String consumerGroupId;
        private final String mergerOutputTopicName = "merged";


        public Merger(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false)); //needed for at least once

            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());

            // NOTE(DEFAULT BUT MADE EXPLICIT): Used only the first time the group starts: after the first commit the group always resumes from its own offset
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);

            consumer.subscribe(Arrays.asList("sensors1", "sensors2"));
            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()); //default string serializer offered by Kafka's Java API
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);


            int numConsumed = 0;

            //Keep messages coming from the two topics
            HashMap<String, Integer> topic1Messages = new HashMap<>();
            HashMap<String, Integer> topic2Messages = new HashMap<>();
            while (true) {
                //Behave as consumer first
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, Integer> record : records) {
                    System.out.println("Partition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + record.key() +
                            "\tValue: " + record.value());
                    if (record.topic().equals("sensors1")) {
                        topic1Messages.put(record.key(), record.value());
                    } else if (record.topic().equals("sensors2")) {
                        topic2Messages.put(record.key(), record.value());
                    }
                    //NOTE: AT EACH ITERATION WE NEED TO PRODUCE A mergedTopic message!!
                    // If a key is not present in either ones of the map, the default value should be 0 for that key
                    int value1 = topic1Messages.getOrDefault(record.key(), 0);   // latest value from sensors1, or 0
                    int value2 = topic2Messages.getOrDefault(record.key(), 0);   // latest value from sensors2, or 0
                    int mergedValues = value1 + value2;

                    final ProducerRecord<String, Integer> producerRecord = new ProducerRecord<>(mergerOutputTopicName, record.key(), mergedValues); //record to send: destination topic + key + value
                    producer.send(producerRecord);
                    producer.flush(); //blocking till ack is received

                }
                //At least once! commit the offset only after sums are written
                consumer.commitSync();
            }
        }
    }

    private static class Validator {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String producerTransactionalId = UUID.randomUUID().toString();


        public Validator(String serverAddr, String consumerGroupId) {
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

            //Read only messages from committed transactions
            consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            //Consumer doesn't commit automatically, but within the producer transaction
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);

            consumer.subscribe(Collections.singletonList("merged"));


            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());
            //We need a transactional producer
            producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, producerTransactionalId);
            producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(true));

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);
            producer.initTransactions();

            List<String> outputTopics = Arrays.asList("output1", "output2");

            while (true) {
                // Read a batch
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));

                /* * * * * * TRANSACTION OPEN * * * * * */
                producer.beginTransaction();
                for (final ConsumerRecord<String, Integer> record : records) {
                    System.out.println("Partition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + record.key() +
                            "\tValue: " + record.value()
                    );
                    producer.send(new ProducerRecord<>(outputTopics.get(0), record.key(), record.value()));
                    producer.send(new ProducerRecord<>(outputTopics.get(1), record.key(), record.value()));
                }
                //Manually commits offsets
                final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
                for (final TopicPartition partition : records.partitions()) {
                    final List<ConsumerRecord<String, Integer>> partitionRecords = records.records(partition);
                    final long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                    map.put(partition, new OffsetAndMetadata(lastOffset + 1));
                }

                //Offsets are added to the same transaction
                producer.sendOffsetsToTransaction(map, consumer.groupMetadata());

                //Both writes become definitive together
                producer.commitTransaction();

            }
        }
    }
}

