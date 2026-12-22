package it.polimi.nsds.kafka.mc.lab1.ex2;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.Properties;

// NOTE: EXERCISE 2 - "C2 is too slow: how can you improve the performance of the system?"
// Start several instances of this same class in the SAME consumer group. The code does not change.
// Kafka assigns each partition of the input topic to exactly one instance of the group, so the instances
// work in parallel. The input topic needs at least as many partitions as instances.
//
// NOTE: "What happens if one consumer fails?"
// The group rebalances: the partitions of the failed instance are reassigned to the remaining ones, which
// resume from the last committed offset. The records processed after that commit are processed again,
// so duplicates are possible in the output topic.
//
// NOTE: "What happens if you start multiple consumers?"
// The partitions are redistributed among the instances. With more instances than partitions the extra ones
// receive nothing and act as spares. Records are still read in order within each partition, hence for each key.
public class Consumer2 {
    // NOTE: every instance started without arguments uses this same group id: that is what makes them share the work
    private static final String defaultGroupId = "groupB";
    // NOTE: create it with 4 partitions BEFORE starting: created automatically it has 1 partition and one instance does all the work
    private static final String defaultTopic = "topicLab1Ex1";

    private static final String serverAddr = "localhost:9092";
    private static final boolean autoCommit = true;
    // NOTE: after a failure the new owner of a partition restarts from the last commit: up to 15 s of records are processed twice
    private static final int autoCommitIntervalMs = 15000;

    private static final String offsetResetStrategy = "earliest";

    public static void main(String[] args) {
        // If there are arguments, use the first as group and the second as topic.
        // Otherwise, use default group and topic.
        String groupId = args.length >= 1 ? args[0] : defaultGroupId;
        String topic = args.length >= 2 ? args[1] : defaultTopic;

        // Consumer
        final Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(autoCommit));
        properties.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, String.valueOf(autoCommitIntervalMs));

        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetResetStrategy);

        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // Producer
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        final KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);
        // NOTE: subscribing with the group id above is what puts this instance in the group: Kafka then decides its partitions
        consumer.subscribe(Collections.singletonList(topic));
        while (true) {
            // NOTE: poll returns records only from the partitions assigned to THIS instance
            final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
            for (final ConsumerRecord<String, String> record : records) {
                // NOTE: the partition printed here shows which partitions this instance got; it changes after a rebalance
                System.out.print("Consumer group: " + groupId + "\t");
                System.out.println("Partition: " + record.partition() +
                        "\tOffset: " + record.offset() +
                        "\tKey: " + record.key() +
                        "\tValue: " + record.value() +
                        "\tValue to lowercase: " + record.value().toLowerCase()
                );
                // NOTE: same key as the input record, so records with the same key stay in order in the output topic too
                final ProducerRecord<String, String> lowercaseRecord = new ProducerRecord<>("lowercaseTopic", record.key(), record.value().toLowerCase());
                producer.send(lowercaseRecord);
                System.out.println("[C2]: Sent new lowercase record!");
            }
        }
    }
}