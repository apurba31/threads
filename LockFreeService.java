package com.example.threads.lockfree;

import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Spring service that runs each lock-free demo and returns
 * a summary result map — consumed by LockFreeController.
 *
 * Mirrors the existing ConcurrencyService pattern.
 */
@Service
public class LockFreeService {

    /** Run AtomicLong vs LongAdder comparison. Returns timing in ms. */
    public Map<String, Object> runAtomicBenchmark() throws InterruptedException {
        int THREADS = 4, OPS = 500_000;
        var atomicCounter = new java.util.concurrent.atomic.AtomicLong(0);
        var adder         = new java.util.concurrent.atomic.LongAdder();

        // AtomicLong
        Thread[] ts = new Thread[THREADS];
        long s = System.nanoTime();
        for (int i = 0; i < THREADS; i++) {
            ts[i] = new Thread(() -> { for (int j = 0; j < OPS; j++) atomicCounter.incrementAndGet(); });
            ts[i].start();
        }
        for (Thread t : ts) t.join();
        long atomicMs = (System.nanoTime() - s) / 1_000_000;

        // LongAdder
        s = System.nanoTime();
        for (int i = 0; i < THREADS; i++) {
            ts[i] = new Thread(() -> { for (int j = 0; j < OPS; j++) adder.increment(); });
            ts[i].start();
        }
        for (Thread t : ts) t.join();
        long adderMs = (System.nanoTime() - s) / 1_000_000;

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("threads", THREADS);
        result.put("opsPerThread", OPS);
        result.put("atomicLong_ms", atomicMs);
        result.put("longAdder_ms", adderMs);
        result.put("longAdder_speedup", String.format("%.2fx", (double) atomicMs / adderMs));
        return result;
    }

    /** Run SPSC ring buffer throughput test. */
    public Map<String, Object> runSpscBenchmark() throws InterruptedException {
        int MESSAGES = 200_000;
        // Reuse the inner class from SPSCQueueDemo
        SPSCQueueDemo.SPSCQueue<Long> queue = new SPSCQueueDemo.SPSCQueue<>(1024);
        var received = new java.util.concurrent.atomic.AtomicLong();

        long start = System.nanoTime();

        Thread producer = new Thread(() -> {
            for (long i = 0; i < MESSAGES; i++) {
                while (!queue.offer(i)) Thread.onSpinWait();
            }
        });
        Thread consumer = new Thread(() -> {
            while (received.get() < MESSAGES) {
                if (queue.poll() != null) received.incrementAndGet();
                else Thread.onSpinWait();
            }
        });

        consumer.start(); producer.start();
        producer.join(); consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("messages", MESSAGES);
        result.put("time_ms", ms);
        result.put("throughput_msg_per_sec", String.format("%,.0f", MESSAGES / (ms / 1000.0)));
        return result;
    }
}
