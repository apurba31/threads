package com.example.threads.thread;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Arrays;

/**
 * STANDARD JAVA QUEUES BENCHMARK
 * ──────────────────────────────────
 * Compares standard Java concurrent queue implementations with JCTools.
 *
 * Queue types tested:
 *   ArrayBlockingQueue  – Bounded, uses ReentrantLock (slower but bounded)
 *   LinkedBlockingQueue – Unbounded, uses ReentrantLock (more memory)
 *   ConcurrentLinkedQueue – Unbounded, lock-free with CAS (better than locks)
 *   SynchronousQueue – Direct hand-off, no storage
 *
 * These are the baseline for comparing against JCTools which provides
 * significantly better throughput and latency for high-frequency trading scenarios.
 */
public class StandardQueueBenchmark {

    // Simulated order event with timestamp (same as JCToolsQueueDemo)
    record Order(long id, String symbol, double price, int quantity, char side, long timestampNanos) {}
    
    // Latency statistics helper
    static class LatencyStats {
        long[] latencies;
        int count;
        
        LatencyStats(int capacity) {
            this.latencies = new long[capacity];
            this.count = 0;
        }
        
        void record(long latencyNanos) {
            if (count < latencies.length) {
                latencies[count++] = latencyNanos;
            }
        }
        
        void printStats() {
            if (count == 0) return;
            
            Arrays.sort(latencies, 0, count);
            long min = latencies[0];
            long max = latencies[count - 1];
            long p50 = latencies[count / 2];
            long p99 = latencies[(int)(count * 0.99)];
            long p999 = latencies[(int)(count * 0.999)];
            long sum = 0;
            for (int i = 0; i < count; i++) sum += latencies[i];
            long avg = sum / count;
            
            System.out.printf("  Latency: min=%,d ns  avg=%,d ns  p50=%,d ns  p99=%,d ns  p99.9=%,d ns  max=%,d ns%n",
                    min, avg, p50, p99, p999, max);
            System.out.printf("           min=%.2f µs  avg=%.2f µs  p50=%.2f µs  p99=%.2f µs  p99.9=%.2f µs  max=%.2f µs%n%n",
                    min/1000.0, avg/1000.0, p50/1000.0, p99/1000.0, p999/1000.0, max/1000.0);
        }
    }

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Standard Java Queues Benchmark ===\n");

        benchmarkArrayBlockingQueue();
        benchmarkLinkedBlockingQueue();
        benchmarkConcurrentLinkedQueue(); 
        benchmarkSynchronousQueue();
    }

    // ── 1. ArrayBlockingQueue: bounded, thread-safe with lock ─────────────────
    // Pros: Bounded memory, simple
    // Cons: Lock contention, slower than lock-free
    static void benchmarkArrayBlockingQueue() throws InterruptedException {
        System.out.println("--- ArrayBlockingQueue (1 producer, 1 consumer) ---");

        BlockingQueue<Order> queue = new ArrayBlockingQueue<>(4096);
        int count = 200_000;
        AtomicLong received = new AtomicLong();
        LatencyStats latencies = new LatencyStats(count);

        long start = System.nanoTime();

        Thread producer = new Thread(() -> {
            try {
                for (int i = 0; i < count; i++) {
                    Order o = new Order(i, "AAPL", 150.0 + i * 0.01, 100, 'B', System.nanoTime());
                    queue.put(o); // blocking put
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "abq-producer");

        Thread consumer = new Thread(() -> {
            try {
                while (received.get() < count) {
                    Order o = queue.poll(100, TimeUnit.MILLISECONDS);
                    if (o != null) {
                        long latency = System.nanoTime() - o.timestampNanos();
                        latencies.record(latency);
                        received.incrementAndGet();
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "abq-consumer");

        consumer.start();
        producer.start();
        producer.join();
        consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                count, ms, count / (ms / 1000.0));
        latencies.printStats();
    }

    // ── 2. LinkedBlockingQueue: unbounded, thread-safe with lock ───────────────
    // Pros: Unbounded (won't block on full), flexible
    // Cons: Lock contention, higher memory, slower
    static void benchmarkLinkedBlockingQueue() throws InterruptedException {
        System.out.println("--- LinkedBlockingQueue (4 producers, 1 consumer) ---");

        BlockingQueue<Order> queue = new LinkedBlockingQueue<>();
        int producers = 4;
        int perProducer = 50_000;
        int total = producers * perProducer;
        AtomicLong received = new AtomicLong();
        LatencyStats latencies = new LatencyStats(total);

        long start = System.nanoTime();

        Thread[] producerThreads = new Thread[producers];
        for (int p = 0; p < producers; p++) {
            final int pid = p;
            producerThreads[p] = new Thread(() -> {
                try {
                    for (int i = 0; i < perProducer; i++) {
                        Order o = new Order(pid * 100_000L + i, "MSFT", 300.0, 50, 'S', System.nanoTime());
                        queue.put(o);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "lbq-producer-" + p);
        }

        Thread consumer = new Thread(() -> {
            try {
                while (received.get() < total) {
                    Order o = queue.poll(100, TimeUnit.MILLISECONDS);
                    if (o != null) {
                        long latency = System.nanoTime() - o.timestampNanos();
                        latencies.record(latency);
                        received.incrementAndGet();
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "lbq-consumer");

        consumer.start();
        for (Thread t : producerThreads) t.start();
        for (Thread t : producerThreads) t.join();
        consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                total, ms, total / (ms / 1000.0));
        latencies.printStats();
    }

    // ── 3. ConcurrentLinkedQueue: unbounded, lock-free with CAS operations ────
    // Pros: Lock-free, unbounded
    // Cons: No blocking operations, slower than specialized lock-free queues like JCTools
    static void benchmarkConcurrentLinkedQueue() throws InterruptedException {
        System.out.println("--- ConcurrentLinkedQueue (4 producers, 1 consumer) ---");

        ConcurrentLinkedQueue<Order> queue = new ConcurrentLinkedQueue<>();
        int producers = 4;
        int perProducer = 50_000;
        int total = producers * perProducer;
        AtomicLong received = new AtomicLong();
        LatencyStats latencies = new LatencyStats(total);

        long start = System.nanoTime();

        Thread[] producerThreads = new Thread[producers];
        for (int p = 0; p < producers; p++) {
            final int pid = p;
            producerThreads[p] = new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    Order o = new Order(pid * 100_000L + i, "GOOG", 2500.0, 10, 'B', System.nanoTime());
                    queue.offer(o); // non-blocking offer
                }
            }, "clq-producer-" + p);
        }

        Thread consumer = new Thread(() -> {
            while (received.get() < total) {
                Order o = queue.poll();
                if (o != null) {
                    long latency = System.nanoTime() - o.timestampNanos();
                    latencies.record(latency);
                    received.incrementAndGet();
                } else {
                    Thread.onSpinWait(); // spin instead of blocking
                }
            }
        }, "clq-consumer");

        consumer.start();
        for (Thread t : producerThreads) t.start();
        for (Thread t : producerThreads) t.join();
        consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                total, ms, total / (ms / 1000.0));
        latencies.printStats();
    }

    // ── 4. SynchronousQueue: direct hand-off, no buffering ────────────────────
    // Pros: Guarantees direct hand-off (each put waits for take)
    // Cons: No buffering, only suitable for specific patterns
    static void benchmarkSynchronousQueue() throws InterruptedException {
        System.out.println("--- SynchronousQueue (1 producer, 1 consumer) ---");

        SynchronousQueue<Order> queue = new SynchronousQueue<>();
        int count = 50_000; // reduced count as no buffering makes this slower
        AtomicLong received = new AtomicLong();
        LatencyStats latencies = new LatencyStats(count);

        long start = System.nanoTime();

        Thread producer = new Thread(() -> {
            try {
                for (int i = 0; i < count; i++) {
                    Order o = new Order(i, "TSLA", 250.0 + i * 0.01, 50, 'S', System.nanoTime());
                    queue.put(o); // blocks until consumer takes
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "sq-producer");

        Thread consumer = new Thread(() -> {
            try {
                while (received.get() < count) {
                    Order o = queue.take(); // blocks until item available
                    long latency = System.nanoTime() - o.timestampNanos();
                    latencies.record(latency);
                    received.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "sq-consumer");

        consumer.start();
        producer.start();
        producer.join();
        consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                count, ms, count / (ms / 1000.0));
        latencies.printStats();
    }
}
