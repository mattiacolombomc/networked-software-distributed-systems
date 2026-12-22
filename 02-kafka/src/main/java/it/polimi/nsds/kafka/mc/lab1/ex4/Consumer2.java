package it.polimi.nsds.kafka.mc.lab1.ex4;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;

public class Consumer2 {
    private static final String defaultGroupId = "groupB";
    private static final String defaultTopic = "topicLab1Ex1";
    // NOTE: its own output topic: the values are Integers, lowercaseTopic already holds the Strings of ex 1-3
    private static final String defaultOutputTopic = "countTopic";

    private static final String serverAddr = "localhost:9092";
    // Allow multiple instances to run by implementing random UUIDs
    private static final String producerTransactionalId = UUID.randomUUID().toString();


    public static void main(String[] args) {
        // If there are arguments, use the first as group and the second as topic.
        // Otherwise, use default group and topic.
        String consumerGroupId = args.length >= 1 ? args[0] : defaultGroupId;
        String topic = args.length >= 2 ? args[1] : defaultTopic;
        String outputTopic = args.length >= 3 ? args[2] : defaultOutputTopic;

        /* * * * * * * * * * *  Consumer * * * * * * * * * * */
        final Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);

        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));
        // NOTE: read only messages that belong to committed transactions (aborted ones are skipped).
        // Needed here because the input may come from a transactional producer; whoever reads outputTopic
        // must set it too, otherwise they would also see the messages of our aborted transactions.
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
        consumer.subscribe(Collections.singletonList(topic)); //the consumer subscribes to a list of topic, in this just one topic

        /* * * * * * * * * * *  (Consumer as) Producer * * * * * * * * * * */
        final Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // NOTE: the value sent is the count, an Integer: serializer and producer type change together
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());

        //To achieve EOS properties:
        producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, producerTransactionalId);
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(true));

        final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);

        // NOTE: called once, before any other transactional method. It registers the transactional id with the
        // coordinator and aborts any transaction left open by a previous run with the same id.
        producer.initTransactions();

        /*
         * NOTE: the state of C2. It lives in the memory of this program, outside Kafka: no transaction protects it.
         * After a crash the offsets are safe, but this map is empty again and the counts restart from 1.
         */
        // Save a hashmap to keep track of the number of messages received for each key
        HashMap<String, Integer> msgCountPerKey = new HashMap<>(); //we map keys(String) to their counters (Integer)

        while (true) {
            //Step 1: Read a batch
            final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
            //* * * * * * * * * * *  TRANSACTION OPEN * * * * * * * * * * *
            producer.beginTransaction();
            for (final ConsumerRecord<String, String> record : records) {
                System.out.print("Consumer group: " + consumerGroupId + "\t");
                System.out.println("Partition: " + record.partition() +
                        "\tOffset: " + record.offset() +
                        "\tKey: " + record.key() +
                        "\tValue: " + record.value()
                );



                String key = record.key();
                if (!msgCountPerKey.containsKey(key)) {
                    //if it's not present, add the Key, Counter record with counter value 0
                    msgCountPerKey.put(key, 0);
                }
                //increment the counter for this key
                msgCountPerKey.put(key, msgCountPerKey.get(key) + 1);


                final int count = msgCountPerKey.get(key);
                System.out.println("[C2]: key " + key + " seen " + count + " times");

                // Send the updated count, with the same key as the input record
                final ProducerRecord<String, Integer> countRecord = new ProducerRecord<>(outputTopic, key, count);
                producer.send(countRecord);
                //The message is still part of an OPEN/ONGOING transaction here
            }

            //Save the offset as commitSync() would've done
            //NOTE: the map depends on the batch, not on the single message
            final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
            for (final TopicPartition partition : records.partitions()) {
                final List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);
                final long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                map.put(partition, new OffsetAndMetadata(lastOffset + 1));
            }

            //offsets are added to the SAME transaction
            producer.sendOffsetsToTransaction(map, consumer.groupMetadata());
            //...and mark the transaction as closed OUTSIDE the for cycle!
            producer.commitTransaction();
            System.out.println("[C2]: Transaction committed!");
            //* * * * * * * * * * *  TRANSACTION CLOSE * * * * * * * * * * *

        }
    }
}