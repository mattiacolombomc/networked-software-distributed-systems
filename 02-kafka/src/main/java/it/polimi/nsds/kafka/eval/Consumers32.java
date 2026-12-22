package it.polimi.nsds.kafka.eval;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;

// Group number: 32

// How many partitions can the topics "temperature" and "humidity" have?
/*
 * Any number, from 1 up. Monitor keeps the windows per key, and messages with the same key always go
 * to the same partition, so more partitions don't break the windows.
 */

// Is there any relation between the number of partitions in "temperature" and "humidity"?
/*
 * With a single Monitor no, it reads all the partitions of both topics.
 * With more Monitor instances they must have the same number of partitions. In that case a room is in
 * the same partition number in both topics, and that partition of both topics goes to the same
 * instance, so one instance sees both the temperatures and the humidities of the room.
 *  With different numbers the two windows of a room could end in two different
 * instances and the alert would never be evaluated.
 */

// Is it possible to have more than one instance of Monitor?
// If so, what is the relation between their group id?
/*
 * Yes, but only if temperature and humidity have the same number of partitions (see above).
 * All the instances must have the same group id, so each partition is read by only one of them.
 * With different group ids every instance would read everything and each alert would be written
 * more times. The instances can be at most as many as the partitions, the others stay idle.
 */

// How many partitions can the topic "alerts" have?
/*
 * Any number, from 1 up. Reactor doesnt keep any state, every alert is processed alone.
 */

// Is it possible to have more than one instance of Reactor?
// If so, what is the relation between their group id?
/*
 * Yes. They must have the same group id (different from the one of Monitor), so every alert is taken
 * by one instance only. With different group ids each instance would execute the reactions for every
 * alert, wich is what we want to avoid. If one instance crashes its partitions go to another one, that
 * restarts from the committed offsets. At most as many instances as the partitions.
 */

// How many partitions can the topic "processedAlerts" have?
/*
 * Any number, from 1 up.
 */

// Which additional topics, if any, do you use? How many partitions can they have?
/*
 * One, "utilityTopic". After reaction1() is done Reactor writes the alert there and commits the offset
 * of alerts. Then it reads the alert again from utilityTopic to do reaction2() and the forward to
 * processedAlerts, and commits the offset of utilityTopic. So if it crashes during reaction2() it
 * restarts from utilityTopic and reaction1() is not executed again.
 * It can have any number of partitions, from 1 up, and there is no relation with alerts because
 * Reactor has no state.
 */

public class Consumers32 {
    public static void main(String[] args) {
        String serverAddr = "localhost:9092";
        int stage = Integer.parseInt(args[0]);
        String groupId = args[1];
        switch (stage) {
            case 1:
                new Monitor(serverAddr, groupId).execute();
                break;
            case 2:
                new Reactor(serverAddr, groupId).execute();
                break;
            default:
                System.err.println("Wrong stage");
        }
    }

    // Simulates the first reaction of the system to an alert (provided, do not modify)
    private static void reaction1(String room, String alert) {
        System.out.println("[reaction1] room=" + room + " " + alert);
    }

    // Simulates the second reaction of the system to an alert (provided, do not modify)
    private static void reaction2(String room, String alert) {
        System.out.println("[reaction2] room=" + room + " " + alert);
    }

    private static class Monitor {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String temperaturesTopic = "temperature";
        private static final String humiditiesTopic = "humidity";
        private static final String outputTopic = "alerts";

        private static final int windowSize = 3;
        private static final double temperatureThreshold = 28;
        private static final double humidityThreshold = 40;

        private final Map<String, Deque<Integer>> temperatureWindows = new HashMap<>();
        private final Map<String, Deque<Integer>> humidityWindows = new HashMap<>();

        public Monitor(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(true));
            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignor.class.getName());
            consumerProps.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, String.valueOf(15000));
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");


            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Arrays.asList(temperaturesTopic, humiditiesTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

            final KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);

            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, Integer> record : records) {
                    System.out.print("Consumer group: " + consumerGroupId + "\t");
                    System.out.println("Partition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + record.key() +
                            "\tValue: " + record.value()
                    );


                    if (record.topic().equals(temperaturesTopic)) {
                        // Process temperature readings
                        String room = record.key();
                        int temperature = record.value();

                        Deque<Integer> tempWindow;
                        // Update the temperature window for the room
                        if (temperatureWindows.containsKey(room)) {
                            tempWindow = temperatureWindows.get(room);
                        } else {
                            tempWindow = new ArrayDeque<>();
                            temperatureWindows.put(room, tempWindow);
                        }

                        tempWindow.addLast(temperature);
                        if (tempWindow.size() > windowSize) {
                            tempWindow.removeFirst();
                        }

                        if (tempWindow.size() == windowSize) {
                            // Check if the average temperature exceeds the threshold
                            double avgTemp = tempWindow.stream().mapToInt(Integer::intValue).average().orElse(0);
                            if (avgTemp > temperatureThreshold) {
                                // Check for the same room if we exceed humidity threshold too

                                // Read the humidity window of the room
                                if (humidityWindows.containsKey(room)) {
                                    Deque<Integer> humidityWindow;
                                    humidityWindow = humidityWindows.get(room);
                                    if (humidityWindow.size() == windowSize) {
                                        double avgHumidity = humidityWindow.stream().mapToInt(Integer::intValue).average().orElse(0);
                                        if (avgHumidity < humidityThreshold) {
                                            //Send the alert
                                            final ProducerRecord<String, String> producedRecord = new ProducerRecord<>(outputTopic, room, "arbitrarystring");
                                            producer.send(producedRecord);
                                            String alertMessage = "Alert for room " + room + ": average temperature = " + avgTemp;
                                            System.out.println(alertMessage);
                                        }
                                    }
                                }


                            }
                        }

                    } else if (record.topic().equals(humiditiesTopic)) {
                        // Process humidity readings
                        String room = record.key();
                        int humidity = record.value();

                        Deque<Integer> humidityWindow;
                        // Update the humidity window for the room
                        if (humidityWindows.containsKey(room)) {
                            humidityWindow = humidityWindows.get(room);
                        } else {
                            humidityWindow = new ArrayDeque<>();
                            humidityWindows.put(room, humidityWindow);
                        }

                        humidityWindow.addLast(humidity);
                        if (humidityWindow.size() > windowSize) {
                            humidityWindow.removeFirst();
                        }

                        if (humidityWindow.size() == windowSize) {
                            // Check if the average humidity is below the threshold
                            double avgHumidity = humidityWindow.stream().mapToInt(Integer::intValue).average().orElse(0);
                            if (avgHumidity < humidityThreshold) {
                                // Check for the same room if the average temperature exceeds the threshold too

                                // Read the temperature window of the room
                                if (temperatureWindows.containsKey(room)) {
                                    Deque<Integer> temperatureWindow;
                                    temperatureWindow = temperatureWindows.get(room);
                                    if (temperatureWindow.size() == windowSize) {
                                        double avgTemp = temperatureWindow.stream().mapToInt(Integer::intValue).average().orElse(0);
                                        if (avgTemp > temperatureThreshold) {
                                            //Send the alert
                                            final ProducerRecord<String, String> producedRecord = new ProducerRecord<>(outputTopic, room, "arbitrarystring");
                                            producer.send(producedRecord);
                                            String alertMessage = "Alert for room " + room + ": average temperature = " + avgTemp;
                                            System.out.println(alertMessage);
                                        }
                                    }
                                }


                            }
                        }

                    }
                }


            }
        }
    }

    private static class Reactor {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inputTopic = "alerts";
        private static final String outputTopic = "processedAlerts";
        private static final String utilityTopic = "utilityTopic";
        private static final boolean autoCommit = false;

        private static final String offsetResetStrategy = "earliest";


        public Reactor(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(autoCommit));
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetResetStrategy);

            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());


            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Arrays.asList(inputTopic, utilityTopic)); // We'll use utilityTopic to verify whether reaction1() has been already executed

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

            final KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);

            while (true) {
                final ConsumerRecords<String, String> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, String> record : records) {
                    System.out.print("Consumer group: " + consumerGroupId + "\t");
                    System.out.println("Partition: " + record.partition() +
                            "\tOffset: " + record.offset() +
                            "\tKey: " + record.key() +
                            "\tValue: " + record.value());

                    //An alert read from alerts: only reaction1(). reaction2() is done when the alert comes back from utilityTopic
                    if (record.topic().equals(inputTopic)) {
                        reaction1(record.key(), record.value());
                        //Write in the utilityTopic that reaction1() has been done for this key and this value
                        producer.send(new ProducerRecord<>(utilityTopic, record.key(), record.value()));
                        producer.flush();
                        final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
                        map.put(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1));
                        consumer.commitSync(map); //Commit only the offset of this alert: reaction1() will not be executed again for it
                    }
                    //An alert read from utilityTopic: reaction1() is already done, so reaction2() and the forward
                    if (record.topic().equals(utilityTopic)) {
                        reaction2(record.key(), record.value());
                        producer.send(new ProducerRecord<>(outputTopic, record.key(), record.value()));
                        producer.flush();
                        final Map<TopicPartition, OffsetAndMetadata> map2 = new HashMap<>();
                        map2.put(new TopicPartition(utilityTopic, record.partition()), new OffsetAndMetadata(record.offset() + 1));
                        consumer.commitSync(map2);
                    }

                }

            }
        }
    }
}
