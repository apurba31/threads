package com.example.threads.lockfree;

import org.jctools.queues.MpscArrayQueue;
import org.jctools.queues.MpmcArrayQueue;
import org.jctools.queues.SpscArrayQueue;

import java.util.concurrent.atomic.AtomicLong;
import java.util.Arrays;

/**
 * JCTOOLS QUEUE DEMO
 * ──────────────────
 * JCTools (Java Concurrency Tools) provides the fastest off-the-shelf
 * lock-free queues for the JVM. Used in Netty, Akka, and many HFT systems.
 *
 * Queue types:
 *   SpscArrayQueue  – Single Producer, Single Consumer  (fastest)
 *   MpscArrayQueue  – Multiple Producers, Single Consumer  (most common in HFT)
 *   MpmcArrayQueue  – Multiple Producers, Multiple Consumers  (most flexible)
 *
 * All are fixed-size ring buffers. Size must be a power of 2 (JCTools rounds up).
 *
 * Dependency in build.gradle:
 *   implementation 'org.jctools:jctools-core:4.0.5'
 */
public class JCToolsQueueDemo {

    // Simulated order event with timestamp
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
        System.out.println("=== JCTools Queue Demo ===\n");

        demoSpsc();
        demoMpsc();
        demoMpmc();
    }

    // ── 1. SPSC: one producer thread, one consumer thread ────────────────────
    static void demoSpsc() throws InterruptedException {
        System.out.println("--- SpscArrayQueue (1 producer, 1 consumer) ---");

        SpscArrayQueue<Order> queue = new SpscArrayQueue<>(4096);
        int count = 200_000;
        AtomicLong received = new AtomicLong();
        LatencyStats latencies = new LatencyStats(count);

        long start = System.nanoTime();

        Thread producer = new Thread(() -> {
            for (int i = 0; i < count; i++) {
                Order o = new Order(i, "AAPL", 150.0 + i * 0.01, 100, 'B', System.nanoTime());
                while (!queue.offer(o)) Thread.onSpinWait();
            }
        }, "spsc-producer");

        Thread consumer = new Thread(() -> {
            while (received.get() < count) {
                Order o = queue.poll();
                if (o != null) {
                    long latency = System.nanoTime() - o.timestampNanos();
                    latencies.record(latency);
                    received.incrementAndGet();
                } else {
                    Thread.onSpinWait();
                }
            }
        }, "spsc-consumer");

        consumer.start(); producer.start();
        producer.join(); consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                count, ms, count / (ms / 1000.0));
        latencies.printStats();
    }

    // ── 2. MPSC: multiple producer threads, ONE consumer thread ──────────────
    // This is the most common pattern in HFT: many market data feeds or
    // strategy threads producing, one order router consuming.
    static void demoMpsc() throws InterruptedException {
        System.out.println("--- MpscArrayQueue (4 producers, 1 consumer) ---");

        MpscArrayQueue<Order> queue = new MpscArrayQueue<>(4096);
        int producers    = 4;
        int perProducer  = 50_000;
        int total        = producers * perProducer;
        AtomicLong received = new AtomicLong();
        LatencyStats latencies = new LatencyStats(total);

        long start = System.nanoTime();

        Thread[] producerThreads = new Thread[producers];
        for (int p = 0; p < producers; p++) {
            final int pid = p;
            producerThreads[p] = new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    Order o = new Order(pid * 100_000L + i, "MSFT", 300.0, 50, 'S', System.nanoTime());
                    while (!queue.offer(o)) Thread.onSpinWait();
                }
            }, "mpsc-producer-" + p);
        }

        Thread consumer = new Thread(() -> {
            while (received.get() < total) {
                // drain() is more efficient than polling one-by-one
                queue.drain(o -> {
                    long latency = System.nanoTime() - o.timestampNanos();
                    latencies.record(latency);
                    received.incrementAndGet();
                }, 256);
                if (queue.isEmpty()) Thread.onSpinWait();
            }
        }, "mpsc-consumer");

        consumer.start();
        for (Thread t : producerThreads) t.start();
        for (Thread t : producerThreads) t.join();
        consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                total, ms, total / (ms / 1000.0));
        latencies.printStats();
    }

    // ── 3. MPMC: multiple producers AND multiple consumers ───────────────────
    // Use when you have a thread pool of workers all consuming from one queue.
    static void demoMpmc() throws InterruptedException {
        System.out.println("--- MpmcArrayQueue (4 producers, 4 consumers) ---");

        MpmcArrayQueue<Order> queue = new MpmcArrayQueue<>(8192);
        int producers   = 4;
        int consumers   = 4;
        int perProducer = 50_000;
        int total       = producers * perProducer;
        AtomicLong received = new AtomicLong();
        LatencyStats latencies = new LatencyStats(total);

        long start = System.nanoTime();

        Thread[] producerThreads = new Thread[producers];
        Thread[] consumerThreads = new Thread[consumers];

        for (int p = 0; p < producers; p++) {
            final int pid = p;
            producerThreads[p] = new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    Order o = new Order(pid * 100_000L + i, "GOOG", 175.0, 200, 'B', System.nanoTime());
                    while (!queue.offer(o)) Thread.onSpinWait();
                }
            }, "mpmc-producer-" + p);
        }

        for (int c = 0; c < consumers; c++) {
            consumerThreads[c] = new Thread(() -> {
                while (received.get() < total) {
                    Order o = queue.poll();
                    if (o != null) {
                        long latency = System.nanoTime() - o.timestampNanos();
                        latencies.record(latency);
                        received.incrementAndGet();
                    } else {
                        Thread.onSpinWait();
                    }
                }
            }, "mpmc-consumer-" + c);
        }

        for (Thread t : consumerThreads) t.start();
        for (Thread t : producerThreads) t.start();
        for (Thread t : producerThreads) t.join();
        for (Thread t : consumerThreads) t.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                total, ms, total / (ms / 1000.0));
        latencies.printStats();
    }
}
