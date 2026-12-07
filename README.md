# spring-kafka-async-commit-repro

Minimal reproducer for a Spring for Apache Kafka issue: with an async (`CompletableFuture`) `@KafkaListener` and a seek-based `DefaultErrorHandler`, a failed record's offset is committed before the record is redelivered or recovered. If the application context is closed in that interval, the same consumer group does not deliver the record again after restart, and it never reaches the dead-letter topic.

Issue: https://github.com/spring-projects/spring-kafka/issues/5027

## Run

Requires Java 21 and Docker (Testcontainers starts `apache/kafka:4.2.1`).

```
mvn -Dtest=RestartWindowTest test
mvn -Dtest=RestartWindowTest test -Dspring-kafka.version=4.1.3
mvn -Dtest=RestartWindowTest test -Dprobe.await=true      # 4.2+: awaitAsyncResultsOnStop=true
```

The test **fails** while the problem is present: it expects the failed record to be dead-lettered exactly once after a restart, as it is with a blocking listener.

## What the test does

Per round (3 rounds, async listener and blocking listener):

1. New 1-partition topic and group. Produce `fail-fast` (offset 0, always fails) and `slow-ok` (offset 1, succeeds after 3 s).
2. Phase 1: start the context. Once offset 0 has failed (async) or is mid-retry (blocking), and is not yet recovered, close the context normally.
3. Produce a `sentinel`. Phase 2: a new context with the same group runs until the sentinel is consumed and offset 0 is recovered or the listener is idle for 5 s.
4. Read the dead-letter topic to its end offset and report committed offsets (from the broker), deliveries per phase and dead-letter count.

Setup: non-transactional record listener, no listener-level `KafkaListenerErrorHandler`, `DefaultErrorHandler(DeadLetterPublishingRecoverer, new FixedBackOff(0, 2))`, default `seekAfterError=true`.

## Observed (Windows 11, Docker Desktop, Java 21)

| Version | Listener | Result |
|---|---|---|
| 4.2.0, 4.2.0 + `awaitAsyncResultsOnStop`, 4.1.3 | async | offset 0 skipped after restart in 9/9 rounds (committed offset was 1 before close) |
| same three | blocking, closed mid-retry | offset 0 redelivered and dead-lettered once in 9/9 rounds |

These are outcomes at the chosen close point, not an estimate of how often a normal shutdown hits the interval.

Uses only synthetic test data and a disposable local Kafka container.
