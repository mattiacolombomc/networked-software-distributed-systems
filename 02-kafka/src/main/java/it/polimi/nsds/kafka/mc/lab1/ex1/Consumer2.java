package it.polimi.nsds.kafka.mc.lab1.ex1;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.Future;

public class Consumer2 {
    private static final String defaultGroupId = "groupB";
    private static final String defaultTopic = "topicLab1Ex1";

    private static final String serverAddr = "localhost:9092";
    private static final boolean autoCommit = true;
    private static final int autoCommitIntervalMs = 15000;



    // Default is "latest". Used ONLY if my group has no committed offset yet:
    // "earliest" = start from the beginning of the log, "latest" = only messages produced from now on.
    // If the group already committed an offset, it always resumes from there.
    private static final String offsetResetStrategy = "earliest";

    public static void main(String[] args) {
        // If there are arguments, use the first as group and the second as topic.
        // Otherwise, use default group and topic.
        String groupId = args.length >= 1 ? args[0] : defaultGroupId;
        String topic = args.length >= 2 ? args[1] : defaultTopic;

        /* CONSUMER AS CONSUMER PROPERTIES*/
        final Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(autoCommit));
        properties.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, String.valueOf(autoCommitIntervalMs));

        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetResetStrategy); //NOTE: where a group with no committed offset starts: from now on ("latest") or from the very beginning ("earliest")

        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()); //default de-serializer for strings
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        /* CONSUMER AS PUBLISHER PROPERTIES*/
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()); //default string serializer offered by Kafka's Java API
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        final KafkaProducer<String, String> producer = new KafkaProducer<>(props); //generic producer allocation

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(Collections.singletonList(topic)); //the consumer subscribes to a list of topic, in this just one topic
        while (true) {
            //NOTE: blocking method until there are new records in the list of topics or for a specified timeout;
            // stores them in a ConsumerRecords object
            final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
            for (final ConsumerRecord<String, String> record : records) {
                System.out.print("Consumer group: " + groupId + "\t");
                System.out.println("Partition: " + record.partition() +
                        "\tOffset: " + record.offset() +
                        "\tKey: " + record.key() +
                        "\tValue: " + record.value() +
                        "\tValue to lowercase: " + record.value().toLowerCase()
                );
                //Write the lowercase record to a new topic on the fly (no need to store them beforehand)
                //NOTE: here the consumer acts as producer!
                final ProducerRecord<String, String> lowercaseRecord = new ProducerRecord<>("lowercaseTopic", record.key(), record.value().toLowerCase());
                producer.send(lowercaseRecord);
                System.out.println("[C2]: Sent new lowercase record!");
            }
        }
    }
}