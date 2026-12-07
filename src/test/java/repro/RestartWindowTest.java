package repro;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Two records on one partition: fail-fast (offset 0, always fails) and slow-ok (offset 1, succeeds after 3 s).
 * Phase 1: start the app context; once offset 0 has failed (async) or is mid-retry (blocking), and is not yet
 * recovered, close the context normally (context.close()).
 * Phase 2: produce a sentinel; a new app context with the same group runs until the sentinel is consumed and
 * offset 0 is recovered or the listener is idle.
 * Expectation (at-least-once): offset 0 is dead-lettered exactly once. The test fails if it is skipped.
 * Arms: async (CompletableFuture) listener vs blocking listener (control). Set -Dprobe.await=true to enable
 * awaitAsyncResultsOnStop (4.2+). No process kill.
 */
class RestartWindowTest {

    static final List<String> INPUT = List.of("fail-fast", "slow-ok");

    @Test
    void stopInsideWindow() throws Exception {
        int rounds = Integer.getInteger("probe.rounds", 3);
        try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.2.1")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            System.out.printf("Spring Kafka=%s java=%s awaitAsyncResultsOnStop=%s%n",
                    KafkaTemplate.class.getPackage().getImplementationVersion(), System.getProperty("java.version"),
                    Boolean.getBoolean("probe.await"));
            try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", bootstrap));
                    KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig(bootstrap))) {
                for (int r = 1; r <= rounds; r++) {
                    for (boolean async : List.of(true, false)) {
                        run(admin, producer, bootstrap, r, async);
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(failures.isEmpty(),
                "offset 0 must be retried or dead-lettered after a restart (at-least-once): " + failures);
    }

    private void run(Admin admin, KafkaProducer<String, String> producer, String bootstrap, int round,
            boolean async) throws Exception {
        String topic = "rw-" + round + (async ? "-async" : "-blocking");
        String dlt = topic + "-dlt";
        String group = topic + "-group";
        TopicPartition source = new TopicPartition(topic, 0);
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1), new NewTopic(dlt, 1, (short) 1)))
                .all().get(15, TimeUnit.SECONDS);
        for (String v : INPUT) {
            producer.send(new ProducerRecord<>(topic, 0, v, v)).get(15, TimeUnit.SECONDS);
        }
        List<String> events = new CopyOnWriteArrayList<>();
        ScheduledExecutorService workers = Executors.newScheduledThreadPool(4);
        Long atStop;
        try (var ctx = context(bootstrap, topic, dlt, group, async, events, "p1", workers)) {
            // Stop point (bounded waits, no startup-relative sleep):
            // async: offset 0 has failed once and is not yet recovered; blocking: offset 0 is mid-retry (2nd delivery started).
            await(15_000, () -> async ? events.contains("p1 fail fail-fast")
                    : events.stream().filter("p1 start fail-fast"::equals).count() >= 2, "phase-1 stop point");
            if (async) {
                // Soft wait: on an affected version the broker shows committed=1 here; on a fixed version it never
                // does, and the test simply continues (it must not depend on the premature commit).
                long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1_000);
                while (System.nanoTime() < until && !Long.valueOf(1).equals(committedQuiet(admin, group, source))) {
                    Thread.sleep(20);
                }
            }
            if (events.contains("p1 recovered fail-fast")) {
                throw new IllegalStateException("offset 0 already recovered before stop; window missed");
            }
            atStop = committed(admin, group, source);
        }
        Long afterStop = committed(admin, group, source);
        producer.send(new ProducerRecord<>(topic, 0, "sentinel", "sentinel")).get(15, TimeUnit.SECONDS);
        try (var ctx = context(bootstrap, topic, dlt, group, async, events, "p2", workers)) {
            await(30_000, () -> events.contains("p2 success sentinel"), "phase 2 consumed sentinel");
            await(30_000, () -> {
                long ffDone = events.stream().filter(e -> e.equals("p1 recovered fail-fast") || e.equals("p2 recovered fail-fast")).count();
                return ffDone > 0 || idleFor(events, 5_000);
            }, "phase 2 idle or recovery");
        }
        workers.shutdownNow();
        Long end = committed(admin, group, source);
        List<String> dead = readAll(bootstrap, dlt);
        long ffDlt = dead.stream().filter("fail-fast"::equals).count();
        long ffCalls = events.stream().filter(e -> e.endsWith("start fail-fast")).count();
        long ffP2 = events.stream().filter(e -> e.equals("p2 start fail-fast")).count();
        String verdict = ffDlt == 1 ? "ok (offset 0 recovered to DLT once)"
                : ffDlt > 1 ? "DUPLICATE (offset 0 dead-lettered " + ffDlt + " times)"
                : ffP2 > 0 ? "NOT RECOVERED (offset 0 redelivered after restart but not dead-lettered)"
                : "SKIPPED (offset 0 not delivered again after restart and not dead-lettered)";
        System.out.printf("ROUND %d %-8s committed beforeClose=%s afterClose=%s end=%s | offset0 deliveries total=%d (phase2=%d) dlt=%d | %s%n",
                round, async ? "async" : "blocking", atStop, afterStop, end, ffCalls, ffP2, ffDlt, verdict);
        System.out.println("TRACE " + events);
        if (ffDlt != 1) {
            failures.add("round " + round + " " + (async ? "async" : "blocking") + ": " + verdict);
        }
    }

    final List<String> failures = new CopyOnWriteArrayList<>();
    final java.util.concurrent.atomic.AtomicLong lastEvent = new java.util.concurrent.atomic.AtomicLong(System.nanoTime());

    boolean idleFor(List<String> events, long ms) {
        return System.nanoTime() - lastEvent.get() >= TimeUnit.MILLISECONDS.toNanos(ms);
    }

    static void await(long timeoutMs, java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    static Long committedQuiet(Admin admin, String group, TopicPartition tp) {
        try {
            return committed(admin, group, tp);
        }
        catch (Exception e) {
            return null;
        }
    }

    private AnnotationConfigApplicationContext context(String bootstrap, String topic, String dlt, String group,
            boolean async, List<String> events, String phase, ScheduledExecutorService workers) {
        var pf = new DefaultKafkaProducerFactory<String, String>(producerConfig(bootstrap));
        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(Map.of("bootstrap.servers", bootstrap,
                "key.deserializer", StringDeserializer.class, "value.deserializer", StringDeserializer.class,
                "enable.auto.commit", false, "auto.offset.reset", "earliest")));
        var recoverer = new DeadLetterPublishingRecoverer(new KafkaTemplate<>(pf), (r, e) -> new TopicPartition(dlt, 0));
        recoverer.setFailIfSendResultIsError(true);
        java.util.function.Consumer<String> log = s -> {
            events.add(s);
            lastEvent.set(System.nanoTime());
        };
        factory.setCommonErrorHandler(new DefaultErrorHandler((record, ex) -> {
            recoverer.accept(record, ex);
            log.accept(phase + " recovered " + record.value());
        }, new FixedBackOff(0, 2)));
        factory.getContainerProperties().setPollTimeout(100);
        if (Boolean.getBoolean("probe.await")) {
            try {
                factory.getContainerProperties().getClass().getMethod("setAwaitAsyncResultsOnStop", boolean.class)
                        .invoke(factory.getContainerProperties(), true);
            }
            catch (ReflectiveOperationException e) {
                throw new IllegalStateException("awaitAsyncResultsOnStop not available in this version", e);
            }
            factory.getContainerProperties().setShutdownTimeout(10_000);
        }
        var ctx = new AnnotationConfigApplicationContext();
        ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("probe",
                Map.of("probe.topic", topic, "probe.group", group)));
        ctx.register(KafkaConfig.class);
        ctx.registerBean("kafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class, () -> factory);
        if (async) {
            ctx.registerBean(AsyncBean.class, () -> new AsyncBean(log, phase, workers));
        }
        else {
            ctx.registerBean(BlockingBean.class, () -> new BlockingBean(log, phase));
        }
        ctx.refresh();
        return ctx;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableKafka
    static class KafkaConfig {
    }

    static long delay(String value, boolean async) {
        return switch (value) {
            case "fail-fast" -> async ? 250 : 1000; // blocking: slower so the stop lands mid-retry
            case "slow-ok" -> 3000;
            default -> 25; // sentinel
        };
    }

    public static class AsyncBean {
        final java.util.function.Consumer<String> log;
        final String phase;
        final ScheduledExecutorService workers;

        AsyncBean(java.util.function.Consumer<String> log, String phase, ScheduledExecutorService workers) {
            this.log = log;
            this.phase = phase;
            this.workers = workers;
        }

        @KafkaListener(topics = "${probe.topic}", groupId = "${probe.group}")
        public CompletableFuture<Void> receive(ConsumerRecord<String, String> record) {
            log.accept(phase + " start " + record.value());
            var f = new CompletableFuture<Void>();
            boolean fail = record.value().startsWith("fail-");
            workers.schedule(() -> {
                if (fail) {
                    log.accept(phase + " fail " + record.value());
                    f.completeExceptionally(new IllegalStateException("synthetic failure"));
                }
                else {
                    log.accept(phase + " success " + record.value());
                    f.complete(null);
                }
            }, delay(record.value(), true), TimeUnit.MILLISECONDS);
            return f;
        }
    }

    public static class BlockingBean {
        final java.util.function.Consumer<String> log;
        final String phase;

        BlockingBean(java.util.function.Consumer<String> log, String phase) {
            this.log = log;
            this.phase = phase;
        }

        @KafkaListener(topics = "${probe.topic}", groupId = "${probe.group}")
        public void receive(ConsumerRecord<String, String> record) throws InterruptedException {
            log.accept(phase + " start " + record.value());
            boolean fail = record.value().startsWith("fail-");
            Thread.sleep(delay(record.value(), false));
            if (fail) {
                log.accept(phase + " fail " + record.value());
                throw new IllegalStateException("synthetic failure");
            }
            log.accept(phase + " success " + record.value());
        }
    }

    static Map<String, Object> producerConfig(String bootstrap) {
        return Map.of("bootstrap.servers", bootstrap, "key.serializer", StringSerializer.class,
                "value.serializer", StringSerializer.class, "acks", "all");
    }

    static Long committed(Admin admin, String group, TopicPartition tp) throws Exception {
        var m = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS).get(tp);
        return m == null ? null : m.offset();
    }

    static List<String> readAll(String bootstrap, String topic) {
        try (KafkaConsumer<String, String> reader = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap,
                "key.deserializer", StringDeserializer.class, "value.deserializer", StringDeserializer.class,
                "enable.auto.commit", false))) {
            TopicPartition p = new TopicPartition(topic, 0);
            reader.assign(List.of(p));
            reader.seek(p, 0);
            long end = reader.endOffsets(List.of(p), Duration.ofSeconds(10)).get(p);
            List<String> values = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (reader.position(p) < end && System.nanoTime() < deadline) {
                reader.poll(Duration.ofMillis(200)).forEach(r -> values.add(r.value()));
            }
            if (reader.position(p) < end) {
                throw new IllegalStateException("DLT not read to its end offset " + end);
            }
            return values;
        }
    }
}
