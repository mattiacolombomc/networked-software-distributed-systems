package it.polimi.nsds.kafka.admin;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Not part of the course material: an interactive console of ours to manage a local Kafka broker during the labs.
 * It replaces TopicManager and the kafka-*.sh scripts: topics, consumer groups, offsets, lag, messages.
 *
 * In a real terminal: arrows (or j/k) to move, Enter to choose, q or Esc to go back, digits to jump.
 * In the IntelliJ Run window, which is not a terminal: type the number of the entry and press Enter.
 *
 * Start it with ./kafka-tui.sh from the root of the repository, or run this class.
 * Optional argument: the broker address (default localhost:9092).
 *
 * With the argument --nuke there is no menu: it deletes every topic and every consumer group, checks that the
 * broker stayed empty, prints the result and exits (./kafka-tui.sh --nuke, or the run configuration "Kafka NUKE").
 */
public class KafkaTui {
    private static String server = "localhost:9092";
    private static boolean terminal;
    private static AdminClient admin;

    public static void main(String[] args) {
        boolean nukeOnly = false;
        for (String a : args) {
            if (a.equals("--nuke")) nukeOnly = true;
            else server = a;
        }
        terminal = !nukeOnly && isTerminal();

        final Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, server);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "8000");
        admin = AdminClient.create(props);
        try {
            admin.listTopics().names().get(6, TimeUnit.SECONDS);
        } catch (Exception e) {
            System.out.println("Cannot reach the broker at " + server + ". Start it first.");
            admin.close(Duration.ofSeconds(1));
            return;
        }

        if (nukeOnly) {
            boolean clean = false;
            try {
                println("Kafka nuke   broker " + server);
                clean = nuke(false);
            } catch (Exception e) {
                final Throwable t = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
                println("ERROR: " + t.getClass().getSimpleName() + ": " + t.getMessage());
            }
            admin.close(Duration.ofSeconds(2));
            if (!clean) System.exit(1);
            return;
        }

        if (terminal) {
            rawMode(true);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> rawMode(false)));
        }
        final List<String> menu = Arrays.asList(
                "Topics: list (partitions, messages)",
                "Topic: create, or empty and recreate",
                "Topic: delete",
                "Topic: read the messages",
                "Topic: send one message",
                "Groups: list (state, members)",
                "Group: offsets, lag, who reads which partition",
                "Group: move the offsets (re-read from the start, or skip to the end)",
                "Group: delete",
                "NUKE: delete ALL topics and groups, then check the broker is clean",
                "Quit");
        while (true) {
            final int c = choose("Kafka console   broker " + server, menu);
            if (c < 0 || c == menu.size() - 1) break;
            try {
                switch (c) {
                    case 0: listTopics(); break;
                    case 1: createTopic(); break;
                    case 2: deleteTopic(); break;
                    case 3: readTopic(); break;
                    case 4: sendMessage(); break;
                    case 5: listGroups(); break;
                    case 6: groupDetail(); break;
                    case 7: moveOffsets(); break;
                    case 8: deleteGroup(); break;
                    case 9: nuke(true); break;
                    default: break;
                }
            } catch (Exception e) {
                final Throwable t = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
                println("");
                println("ERROR: " + t.getClass().getSimpleName() + ": " + t.getMessage());
                pause();
            }
        }
        clear();
        admin.close(Duration.ofSeconds(2));
        if (terminal) rawMode(false);
    }

    // ------------------------------------------------------------------ topics

    private static List<String> topicNames() throws Exception {
        return admin.listTopics().names().get().stream().filter(n -> !n.startsWith("__")).sorted()
                .collect(Collectors.toList());
    }

    private static Map<TopicPartition, Long> offsets(Collection<TopicPartition> partitions, OffsetSpec spec)
            throws Exception {
        final Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (TopicPartition p : partitions) request.put(p, spec);
        final Map<TopicPartition, Long> result = new HashMap<>();
        admin.listOffsets(request).all().get().forEach((p, info) -> result.put(p, info.offset()));
        return result;
    }

    private static List<TopicPartition> partitionsOf(Collection<String> topics) throws Exception {
        final List<TopicPartition> list = new ArrayList<>();
        admin.describeTopics(topics).allTopicNames().get().forEach((name, d) ->
                d.partitions().forEach(p -> list.add(new TopicPartition(name, p.partition()))));
        list.sort(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition));
        return list;
    }

    private static void listTopics() throws Exception {
        clear();
        final List<String> names = topicNames();
        if (names.isEmpty()) { println("No topics."); pause(); return; }
        final List<TopicPartition> parts = partitionsOf(names);
        final Map<TopicPartition, Long> first = offsets(parts, OffsetSpec.earliest());
        final Map<TopicPartition, Long> last = offsets(parts, OffsetSpec.latest());
        println(String.format("%-28s %10s %10s   %s", "TOPIC", "PARTITIONS", "MESSAGES", "per partition"));
        for (String name : names) {
            long total = 0;
            final StringBuilder per = new StringBuilder();
            int n = 0;
            for (TopicPartition p : parts) {
                if (!p.topic().equals(name)) continue;
                final long count = last.get(p) - first.get(p);
                total += count;
                per.append("P").append(p.partition()).append("=").append(count).append(" ");
                n++;
            }
            println(String.format("%-28s %10d %10d   %s", name, n, total, per));
        }
        println("");
        println("MESSAGES counts the offsets in the log: in a transactional topic it includes the commit markers.");
        pause();
    }

    private static String chooseTopic(String title) throws Exception {
        final List<String> names = topicNames();
        if (names.isEmpty()) { clear(); println("No topics."); pause(); return null; }
        final int c = choose(title, names);
        return c < 0 ? null : names.get(c);
    }

    private static void createTopic() throws Exception {
        clear();
        println("Existing topics: " + topicNames());
        final String name = ask("Topic name", "");
        if (name.isEmpty()) return;
        final int partitions = Integer.parseInt(ask("Partitions", "4"));
        if (topicNames().contains(name)) {
            if (!confirm("Topic " + name + " exists. Delete it and create it again, EMPTY?")) return;
            admin.deleteTopics(Collections.singletonList(name)).all().get();
            print("Deleting");
            for (int i = 0; i < 40 && admin.listTopics().names().get().contains(name); i++) {
                print(".");
                Thread.sleep(250);
            }
            println("");
        }
        // The deletion is asynchronous on the broker: retry for a few seconds if the name is still taken
        for (int attempt = 0; ; attempt++) {
            try {
                admin.createTopics(Collections.singletonList(new NewTopic(name, partitions, (short) 1))).all().get();
                break;
            } catch (ExecutionException e) {
                if (attempt >= 20 || !(e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException))
                    throw e;
                Thread.sleep(500);
            }
        }
        println("Created " + name + " with " + partitions + " partitions.");
        pause();
    }

    private static void deleteTopic() throws Exception {
        final String name = chooseTopic("Delete which topic?");
        if (name == null) return;
        clear();
        if (!confirm("Delete topic " + name + " and all its messages?")) return;
        admin.deleteTopics(Collections.singletonList(name)).all().get();
        println("Deleted " + name + ".");
        pause();
    }

    private static void readTopic() throws Exception {
        final String name = chooseTopic("Read which topic?");
        if (name == null) return;
        final int iso = choose("Which messages?", Arrays.asList(
                "read_committed: hide the messages of aborted transactions",
                "read_uncommitted: show everything in the log"));
        if (iso < 0) return;
        final int type = choose("Type of the values?", Arrays.asList("guess", "String", "Integer"));
        if (type < 0) return;
        clear();

        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, server);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, iso == 0 ? "read_committed" : "read_uncommitted");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        final List<ConsumerRecord<byte[], byte[]>> all = new ArrayList<>();
        // No group id: this reader assigns itself all the partitions and never commits, so it disturbs nobody
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            final List<TopicPartition> parts = partitionsOf(Collections.singletonList(name));
            consumer.assign(parts);
            consumer.seekToBeginning(parts);
            final Map<TopicPartition, Long> end = consumer.endOffsets(parts);
            final long deadline = System.currentTimeMillis() + 15000;
            while (System.currentTimeMillis() < deadline) {
                boolean done = true;
                for (TopicPartition p : parts) if (consumer.position(p) < end.get(p)) done = false;
                if (done) break;
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(400))) all.add(r);
            }
        }
        boolean asInt = type == 2;
        if (type == 0 && !all.isEmpty()) {
            int four = 0, text = 0;
            for (ConsumerRecord<byte[], byte[]> r : all) {
                if (r.value() != null && r.value().length == 4) four++;
                if (asText(r.value()) != null) text++;
            }
            asInt = four == all.size() && text < all.size() * 0.5;
        }
        final Map<Integer, Integer> perPartition = new TreeMap<>();
        final Map<String, Integer> pairs = new HashMap<>();
        final int show = 40;
        if (all.size() > show) println("... " + (all.size() - show) + " older messages not shown ...");
        for (int i = 0; i < all.size(); i++) {
            final ConsumerRecord<byte[], byte[]> r = all.get(i);
            final String key = decode(r.key(), false);
            final String value = decode(r.value(), asInt);
            perPartition.merge(r.partition(), 1, Integer::sum);
            pairs.merge(key + "\u0000" + value, 1, Integer::sum);
            if (i >= all.size() - show)
                println(String.format("P%-2d offset %-6d key %-12s value %s", r.partition(), r.offset(), key, value));
        }
        int repeated = 0;
        for (int n : pairs.values()) if (n > 1) repeated += n - 1;
        println("");
        println("Topic " + name + ": " + all.size() + " messages, per partition " + perPartition + ".");
        println("Messages with a (key, value) pair already seen: " + repeated
                + (repeated > 0 ? "   <- duplicates, if every pair should be unique" : ""));
        pause();
    }

    private static void sendMessage() throws Exception {
        final String name = chooseTopic("Send to which topic?");
        if (name == null) return;
        final int type = choose("Type of the value?", Arrays.asList("String", "Integer"));
        if (type < 0) return;
        clear();
        final String key = ask("Key (empty = no key)", "");
        final String value = ask("Value", type == 1 ? "0" : "");
        final byte[] v = type == 1 ? ByteBuffer.allocate(4).putInt(Integer.parseInt(value.trim())).array()
                : value.getBytes(StandardCharsets.UTF_8);
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, server);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            final RecordMetadata ack = producer.send(new ProducerRecord<>(name,
                    key.isEmpty() ? null : key.getBytes(StandardCharsets.UTF_8), v)).get();
            println("Stored in partition " + ack.partition() + " at offset " + ack.offset() + ".");
        }
        pause();
    }

    // ------------------------------------------------------------------ groups

    private static List<String> groupIds() throws Exception {
        return admin.listGroups(ListGroupsOptions.forConsumerGroups()).all().get().stream()
                .map(GroupListing::groupId).sorted().collect(Collectors.toList());
    }

    private static String chooseGroup(String title) throws Exception {
        final List<String> ids = groupIds();
        if (ids.isEmpty()) { clear(); println("No consumer groups."); pause(); return null; }
        final int c = choose(title, ids);
        return c < 0 ? null : ids.get(c);
    }

    private static void listGroups() throws Exception {
        clear();
        final List<String> ids = groupIds();
        if (ids.isEmpty()) { println("No consumer groups."); pause(); return; }
        final Map<String, ConsumerGroupDescription> d = admin.describeConsumerGroups(ids).all().get();
        println(String.format("%-30s %-14s %s", "GROUP", "STATE", "RUNNING CONSUMERS"));
        for (String id : ids)
            println(String.format("%-30s %-14s %d", id, d.get(id).groupState(), d.get(id).members().size()));
        pause();
    }

    private static void groupDetail() throws Exception {
        final String id = chooseGroup("Which group?");
        if (id == null) return;
        clear();
        final ConsumerGroupDescription d = admin.describeConsumerGroups(Collections.singletonList(id)).all().get().get(id);
        println("Group " + id + "   state " + d.groupState() + "   running consumers " + d.members().size());
        println("");
        final Map<TopicPartition, String> owner = new HashMap<>();
        int n = 0;
        for (MemberDescription m : d.members()) {
            n++;
            final List<TopicPartition> mine = new ArrayList<>(m.assignment().topicPartitions());
            mine.sort(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition));
            for (TopicPartition p : mine) owner.put(p, "consumer " + n);
            println("consumer " + n + " (" + m.clientId() + "): "
                    + (mine.isEmpty() ? "no partitions, it is a spare" : mine.toString()));
        }
        if (n > 0) println("");
        final Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(id).partitionsToOffsetAndMetadata().get();
        final Set<TopicPartition> all = new TreeSet<>(
                Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition));
        all.addAll(committed.keySet());
        all.addAll(owner.keySet());
        if (all.isEmpty()) { println("No committed offsets and no assigned partitions."); pause(); return; }
        final Map<TopicPartition, Long> end = offsets(all, OffsetSpec.latest());
        println(String.format("%-26s %-5s %10s %10s %7s   %s", "TOPIC", "PART", "COMMITTED", "LOG END", "LAG", "READ BY"));
        for (TopicPartition p : all) {
            final OffsetAndMetadata c = committed.get(p);
            println(String.format("%-26s %-5d %10s %10d %7s   %s", p.topic(), p.partition(),
                    c == null ? "-" : String.valueOf(c.offset()), end.get(p),
                    c == null ? "-" : String.valueOf(end.get(p) - c.offset()), owner.getOrDefault(p, "-")));
        }
        println("");
        println("COMMITTED = where the group restarts from. \"-\" = never committed: auto.offset.reset decides.");
        println("LAG = messages in the log that the group has not committed yet.");
        pause();
    }

    private static void moveOffsets() throws Exception {
        final String id = chooseGroup("Move the offsets of which group?");
        if (id == null) return;
        final int where = choose("Move them where?", Arrays.asList(
                "to the beginning: the group reads everything again",
                "to the end: the group skips what is in the log now"));
        if (where < 0) return;
        clear();
        final ConsumerGroupDescription d = admin.describeConsumerGroups(Collections.singletonList(id)).all().get().get(id);
        if (!d.members().isEmpty()) {
            println("Group " + id + " has " + d.members().size() + " running consumers. Stop them first.");
            pause();
            return;
        }
        final Set<TopicPartition> parts = admin.listConsumerGroupOffsets(id).partitionsToOffsetAndMetadata().get().keySet();
        if (parts.isEmpty()) { println("The group has no committed offsets."); pause(); return; }
        final Map<TopicPartition, Long> target = offsets(parts, where == 0 ? OffsetSpec.earliest() : OffsetSpec.latest());
        final Map<TopicPartition, OffsetAndMetadata> request = new HashMap<>();
        target.forEach((p, o) -> request.put(p, new OffsetAndMetadata(o)));
        admin.alterConsumerGroupOffsets(id, request).all().get();
        println("Moved " + request.size() + " offsets of group " + id + (where == 0 ? " to the beginning." : " to the end."));
        pause();
    }

    private static void deleteGroup() throws Exception {
        final String id = chooseGroup("Delete which group?");
        if (id == null) return;
        clear();
        if (!confirm("Delete group " + id + " and its committed offsets?")) return;
        admin.deleteConsumerGroups(Collections.singletonList(id)).all().get();
        println("Deleted " + id + ". Next time a consumer uses this id, auto.offset.reset applies.");
        pause();
    }

    /**
     * Clean start before a lab: deletes every topic and every consumer group, then checks that the
     * broker stayed empty.
     *
     * The check is the point. A producer or a consumer left running makes the broker create its topic again right
     * after the delete (missing topics are created on their own, with the broker default of 1 partition), and a
     * group with a running consumer cannot be deleted. Both cases are reported, with the program to stop.
     *
     * @param fromMenu true from the menu (asks to confirm, waits for a key at the end), false with --nuke
     * @return true if the broker has no topics and no consumer groups left
     */
    private static boolean nuke(boolean fromMenu) throws Exception {
        if (fromMenu) clear();
        final List<String> topics = topicNames();
        final List<String> groups = groupIds();
        println("Topics (" + topics.size() + "): " + topics);
        println("Groups (" + groups.size() + "): " + groups);
        final boolean nothingToDelete = topics.isEmpty() && groups.isEmpty();
        if (fromMenu && !nothingToDelete && !confirm("Delete ALL of them?")) return false;

        // NOTE: one group at a time, so a group that is still running does not stop the others from being deleted
        for (String g : groups) {
            try {
                admin.deleteConsumerGroups(Collections.singletonList(g)).all().get();
            } catch (ExecutionException e) {
                // reported below, by the final check
            }
        }
        if (!topics.isEmpty()) {
            try {
                admin.deleteTopics(topics).all().get();
            } catch (ExecutionException e) {
                // reported below, by the final check
            }
        }

        /*
         * Wait before looking again: a program that is still running needs a moment to notice that its topic
         * is gone and to ask for it, which is when the broker creates it again.
         */
        if (!nothingToDelete) {
            print("Checking that nothing comes back ");
            for (int i = 0; i < 10; i++) {
                Thread.sleep(500);
                print(".");
            }
            println("");
        }

        final List<String> topicsLeft = topicNames();
        final List<String> groupsLeft = groupIds();
        final boolean clean = topicsLeft.isEmpty() && groupsLeft.isEmpty();
        println("");
        if (clean) {
            println("BROKER CLEAN: no topics, no consumer groups.");
            println("Create the topics of the exercise BEFORE starting producers and consumers:");
            println("a topic created on its own by the broker has 1 partition.");
        } else {
            println("NOT CLEAN: something is still running.");
            if (!topicsLeft.isEmpty()) {
                final Map<String, TopicDescription> d = admin.describeTopics(topicsLeft).allTopicNames().get();
                for (String t : topicsLeft)
                    println("  topic " + t + " is there again, with " + d.get(t).partitions().size()
                            + " partition(s): a producer or a consumer that uses it is still running");
            }
            if (!groupsLeft.isEmpty()) {
                final Map<String, ConsumerGroupDescription> d = admin.describeConsumerGroups(groupsLeft).all().get();
                for (String g : groupsLeft) {
                    final String who = d.get(g).members().stream()
                            .map(m -> m.clientId() + " on " + m.host()).collect(Collectors.joining(", "));
                    println("  group " + g + ": " + d.get(g).members().size() + " running consumer(s)"
                            + (who.isEmpty() ? "" : " (" + who + ")"));
                }
            }
            println("Stop those programs (the red square in IntelliJ, or Ctrl-C) and run the nuke again.");
        }
        if (fromMenu) pause();
        return clean;
    }

    // ------------------------------------------------------------------ bytes to text

    private static String asText(byte[] b) {
        if (b == null) return null;
        try {
            final String s = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(b)).toString();
            for (int i = 0; i < s.length(); i++) if (s.charAt(i) < 0x20 && s.charAt(i) != '\t') return null;
            return s;
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    private static String decode(byte[] b, boolean asInt) {
        if (b == null) return "null";
        if (asInt && b.length == 4) return String.valueOf(ByteBuffer.wrap(b).getInt());
        final String s = asText(b);
        if (s != null) return s;
        if (b.length == 4) return String.valueOf(ByteBuffer.wrap(b).getInt());
        if (b.length == 8) return String.valueOf(ByteBuffer.wrap(b).getLong());
        final StringBuilder hex = new StringBuilder("0x");
        for (byte x : b) hex.append(String.format("%02x", x));
        return hex.toString();
    }

    // ------------------------------------------------------------------ terminal

    private static boolean isTerminal() {
        try {
            return new ProcessBuilder("sh", "-c", "test -t 0 && test -t 1").inheritIO().start().waitFor() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    private static void rawMode(boolean on) {
        try {
            new ProcessBuilder("sh", "-c", on ? "stty -icanon -echo min 1 time 0 < /dev/tty" : "stty sane < /dev/tty")
                    .inheritIO().start().waitFor();
        } catch (Exception ignored) {
        }
    }

    private static void print(String s) { System.out.print(s); System.out.flush(); }

    private static void println(String s) { System.out.println(s); }

    private static void clear() { if (terminal) print("\033[H\033[2J"); else println(""); }

    private static int readByte() {
        try {
            return System.in.read();
        } catch (IOException e) {
            return -1;
        }
    }

    private static String readLine() {
        final StringBuilder sb = new StringBuilder();
        while (true) {
            final int b = readByte();
            if (b < 0 || b == '\n') break;
            if (b != '\r') sb.append((char) b);
        }
        return sb.toString().trim();
    }

    private static String ask(String prompt, String def) {
        print(prompt + (def.isEmpty() ? "" : " [" + def + "]") + ": ");
        if (terminal) rawMode(false);
        final String line = readLine();
        if (terminal) rawMode(true);
        return line.isEmpty() ? def : line;
    }

    private static boolean confirm(String question) {
        final String a = ask(question + " (y/n)", "n");
        return a.equalsIgnoreCase("y") || a.equalsIgnoreCase("yes") || a.equalsIgnoreCase("s");
    }

    private static void pause() {
        println("");
        if (terminal) {
            print("press any key");
            readByte();
        } else {
            print("press Enter");
            readLine();
        }
    }

    /** Shows a list and returns the index chosen, or -1 to go back. */
    private static int choose(String title, List<String> items) {
        if (!terminal) {
            println("");
            println("== " + title);
            for (int i = 0; i < items.size(); i++) println(String.format("%3d  %s", i + 1, items.get(i)));
            final String line = ask("number (Enter = back)", "");
            try {
                final int n = Integer.parseInt(line);
                return n >= 1 && n <= items.size() ? n - 1 : -1;
            } catch (NumberFormatException e) {
                return -1;
            }
        }
        int sel = 0;
        while (true) {
            final StringBuilder out = new StringBuilder("\033[H\033[2J");
            out.append("\033[1m").append(title).append("\033[0m\n\n");
            for (int i = 0; i < items.size(); i++) {
                final String line = String.format(" %2d  %s ", i + 1, items.get(i));
                out.append(i == sel ? "\033[7m" + line + "\033[0m" : line).append("\n");
            }
            out.append("\n\033[2marrows or j/k: move   Enter: choose   q or Esc: back\033[0m\n");
            print(out.toString());
            final int b = readByte();
            if (b < 0 || b == 'q') return -1;
            if (b == '\r' || b == '\n') return sel;
            if (b == 'j') sel = (sel + 1) % items.size();
            else if (b == 'k') sel = (sel + items.size() - 1) % items.size();
            else if (b >= '1' && b <= '9' && b - '1' < items.size()) sel = b - '1';
            else if (b == 27) {
                // Esc alone means "back"; Esc followed by "[A" or "[B" is an arrow key
                try { Thread.sleep(25); } catch (InterruptedException ignored) { }
                int available = 0;
                try { available = System.in.available(); } catch (IOException ignored) { }
                if (available == 0) return -1;
                final int b2 = readByte();
                final int b3 = readByte();
                if (b2 == '[' || b2 == 'O') {
                    if (b3 == 'A') sel = (sel + items.size() - 1) % items.size();
                    else if (b3 == 'B') sel = (sel + 1) % items.size();
                    else if (b3 == 'D') return -1;
                    else if (b3 == 'C') return sel;
                }
            }
        }
    }
}
