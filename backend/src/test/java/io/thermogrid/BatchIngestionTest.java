package io.thermogrid;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchIngestionTest {
    @Test
    void flushesWhenBatchReachesItsSizeLimit() throws InterruptedException {
        var writes = new AtomicReference<List<TelemetryEvent>>();
        var acknowledged = new CountDownLatch(3);
        var readings = List.of(reading("one"), reading("two"), reading("three"));
        try (var batch = new BatchIngestion(4, 3, Duration.ofHours(1), 1, writes::set, e -> {})) {
            for (var reading : readings) {
                batch.submit(reading, acknowledged::countDown);
            }
            batch.start();
            assertTrue(acknowledged.await(3, TimeUnit.SECONDS));
            assertEquals(readings, writes.get());
        }
    }

    @Test
    void flushesAPartialBatchOnTheTimer() throws InterruptedException {
        var writes = new AtomicReference<List<TelemetryEvent>>();
        var acknowledged = new CountDownLatch(1);
        var reading = reading("one");
        try (var batch = new BatchIngestion(4, 3, Duration.ofMillis(15), 1, writes::set, e -> {})) {
            batch.start();
            batch.submit(reading, acknowledged::countDown);
            assertTrue(acknowledged.await(3, TimeUnit.SECONDS));
            assertEquals(List.of(reading), writes.get());
        }
    }

    @Test
    void concurrentWritersAcknowledgeOnlyAfterCommitAndInDeliveryOrder() throws InterruptedException {
        var allowFirstCommit = new CountDownLatch(1);
        var secondCommitted = new CountDownLatch(1);
        var acknowledged = new CountDownLatch(2);
        var order = new ArrayList<String>();
        try (var batch = new BatchIngestion(4, 1, Duration.ofMillis(2), 2, events -> {
            if (events.getFirst().deviceId().equals("first")) {
                await(allowFirstCommit);
            } else {
                secondCommitted.countDown();
            }
        }, e -> {})) {
            batch.start();
            batch.submit(reading("first"), () -> {
                order.add("first");
                acknowledged.countDown();
            });
            batch.submit(reading("second"), () -> {
                order.add("second");
                acknowledged.countDown();
            });
            assertTrue(secondCommitted.await(3, TimeUnit.SECONDS));
            assertEquals(2, acknowledged.getCount());
            allowFirstCommit.countDown();
            assertTrue(acknowledged.await(3, TimeUnit.SECONDS));
            assertEquals(List.of("first", "second"), order);
        }
    }

    @Test
    void waitsForSpaceWhenQueueIsFull() throws Exception {
        var writerStarted = new CountDownLatch(1);
        var allowWrite = new CountDownLatch(1);
        var acknowledged = new CountDownLatch(3);
        try (var executor = Executors.newSingleThreadExecutor();
             var batch = new BatchIngestion(1, 1, Duration.ofMillis(2), 1, events -> {
                 writerStarted.countDown();
                 await(allowWrite);
             }, e -> {})) {
            batch.start();
            batch.submit(reading("one"), acknowledged::countDown);
            assertTrue(writerStarted.await(3, TimeUnit.SECONDS));
            batch.submit(reading("two"), acknowledged::countDown);
            var third = executor.submit(() -> {
                batch.submit(reading("three"), acknowledged::countDown);
                return null;
            });
            try {
                assertThrows(TimeoutException.class, () -> third.get(100, TimeUnit.MILLISECONDS));
            } finally {
                allowWrite.countDown();
            }
            third.get(3, TimeUnit.SECONDS);
            assertTrue(acknowledged.await(3, TimeUnit.SECONDS));
            assertEquals(1, batch.stats().queueFullWaits());
        }
    }

    @Test
    void writeFailureStopsThePipelineWithoutAcknowledgingTheBatch() throws InterruptedException {
        var failed = new CountDownLatch(1);
        var acknowledged = new AtomicInteger();
        try (var batch = new BatchIngestion(4, 1, Duration.ofMillis(2), 1, events -> {
            throw new IllegalStateException("database unavailable");
        }, e -> failed.countDown())) {
            // Queue the event before starting to make the failure deterministic.
            batch.submit(reading("one"), acknowledged::incrementAndGet);
            batch.start();
            assertTrue(failed.await(3, TimeUnit.SECONDS));
            assertEquals(0, acknowledged.get());
            assertThrows(InterruptedException.class,
                    () -> batch.submit(reading("two"), acknowledged::incrementAndGet));
        }
    }

    private static TelemetryEvent reading(String device) {
        return new TelemetryEvent(UUID.randomUUID(), device, Instant.now(), 20.0, 21.0, 45.0,
                TelemetryEvent.HvacState.HEATING, 0.5);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
