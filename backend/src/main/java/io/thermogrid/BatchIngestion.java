package io.thermogrid;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

final class BatchIngestion implements AutoCloseable {
    @FunctionalInterface
    interface Acknowledgment {
        void send() throws Exception;
    }

    record Stats(int peakQueued, int peakWriters, long queueFullWaits) {}

    private record Delivery(TelemetryEvent event, Acknowledgment acknowledgment, long receivedAtNanos) {}
    private record Batch(long sequence, List<Delivery> deliveries) {}

    private final BlockingQueue<Delivery> queue;
    private final int maxBatchSize;
    private final long flushNanos;
    private final Consumer<List<TelemetryEvent>> store;
    private final Consumer<Exception> onFailure;
    private final int workerCount;
    private final ExecutorService workers;
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final Object assembly = new Object();
    private final Object acknowledgmentOrder = new Object();
    private final AtomicInteger peakQueued = new AtomicInteger();
    private final AtomicInteger activeWriters = new AtomicInteger();
    private final AtomicInteger peakWriters = new AtomicInteger();
    private final LongAdder queueFullWaits = new LongAdder();
    private long nextBatch;
    private long nextAcknowledgment;

    BatchIngestion(int capacity, int maxBatchSize, Duration flush, int workerCount,
                   Consumer<List<TelemetryEvent>> store, Consumer<Exception> onFailure) {
        if (capacity < 1 || maxBatchSize < 1 || flush.isNegative() || flush.isZero() || workerCount < 1) {
            throw new IllegalArgumentException("Queue capacity, batch size, flush interval and workers must be positive");
        }
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.maxBatchSize = maxBatchSize;
        this.flushNanos = flush.toNanos();
        this.store = store;
        this.onFailure = onFailure;
        this.workerCount = workerCount;
        this.workers = Executors.newFixedThreadPool(
                workerCount, Thread.ofPlatform().name("telemetry-batch-", 1).factory());
    }

    void start() {
        for (int i = 0; i < workerCount; i++) {
            workers.execute(this::process);
        }
    }

    void submit(TelemetryEvent event, Acknowledgment acknowledgment) throws InterruptedException {
        requireRunning();
        var delivery = new Delivery(event, acknowledgment, System.nanoTime());
        if (!queue.offer(delivery)) {
            queueFullWaits.increment();
            while (!queue.offer(delivery, 100, TimeUnit.MILLISECONDS)) {
                requireRunning();
            }
        }
        peakQueued.accumulateAndGet(queue.size(), Math::max);
        requireRunning();
    }

    private Batch assemble() throws InterruptedException {
        // One worker assembles at a time so batches get consecutive positions in delivery order.
        synchronized (assembly) {
            requireRunning();
            Delivery first = queue.take();
            List<Delivery> deliveries = new ArrayList<>();
            deliveries.add(first);
            queue.drainTo(deliveries, maxBatchSize - deliveries.size());
            while (deliveries.size() < maxBatchSize) {
                long remaining = flushNanos - (System.nanoTime() - first.receivedAtNanos());
                if (remaining <= 0) {
                    break;
                }
                Delivery next = queue.poll(remaining, TimeUnit.NANOSECONDS);
                if (next == null) {
                    break;
                }
                deliveries.add(next);
                queue.drainTo(deliveries, maxBatchSize - deliveries.size());
            }
            return new Batch(nextBatch++, deliveries);
        }
    }

    private void process() {
        try {
            while (!stopped.get()) {
                Batch batch = assemble();
                requireRunning();
                List<TelemetryEvent> events = new ArrayList<>(batch.deliveries().size());
                for (Delivery delivery : batch.deliveries()) {
                    if (delivery.event() != null) {
                        events.add(delivery.event());
                    }
                }
                if (!events.isEmpty()) {
                    int active = activeWriters.incrementAndGet();
                    peakWriters.accumulateAndGet(active, Math::max);
                    try {
                        store.accept(events);
                    } finally {
                        activeWriters.decrementAndGet();
                    }
                }
                acknowledge(batch);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(e);
        } catch (Exception e) {
            fail(e);
        }
    }

    private void acknowledge(Batch batch) throws Exception {
        synchronized (acknowledgmentOrder) {
            while (batch.sequence() != nextAcknowledgment) {
                requireRunning();
                acknowledgmentOrder.wait();
            }
            requireRunning();
            for (Delivery delivery : batch.deliveries()) {
                delivery.acknowledgment().send();
            }
            nextAcknowledgment++;
            acknowledgmentOrder.notifyAll();
        }
    }

    private void requireRunning() throws InterruptedException {
        if (stopped.get()) {
            throw new InterruptedException("batch ingestion stopped");
        }
    }

    private void fail(Exception cause) {
        if (stopped.compareAndSet(false, true)) {
            // Disconnect outside the assembly and acknowledgment locks.
            try {
                onFailure.accept(cause);
            } finally {
                workers.shutdownNow();
                queue.clear();
            }
        }
    }

    Stats stats() {
        return new Stats(peakQueued.get(), peakWriters.get(), queueFullWaits.sum());
    }

    @Override
    public void close() {
        if (stopped.compareAndSet(false, true)) {
            workers.shutdownNow();
            queue.clear();
        }
    }
}
