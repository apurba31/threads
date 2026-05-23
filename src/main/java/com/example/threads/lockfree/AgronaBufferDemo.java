package com.example.threads.lockfree;

import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ManyToOneConcurrentArrayQueue;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;

/**
 * AGRONA BUFFER DEMO
 * ──────────────────
 * Agrona is the low-level foundation that Aeron (the ultra-low latency
 * messaging library) is built on. It provides:
 *
 *   UnsafeBuffer        — direct off-heap memory, zero GC, direct CPU cache access
 *   ManyToOneConcurrentArrayQueue — lock-free MPSC queue (faster than JDK's)
 *
 * Why off-heap matters in HFT:
 *   - GC pauses can add 1–10ms spikes — catastrophic for sub-millisecond systems
 *   - Off-heap memory is never scanned or moved by the GC
 *   - Direct ByteBuffer maps to physical memory — DMA-friendly for NIC bypass
 *
 * Dependency in build.gradle:
 *   implementation 'org.agrona:agrona:1.23.1'
 */
public class AgronaBufferDemo {

    // ── Simulated binary wire protocol for an order message ──────────────────
    // Offsets into the buffer (like a C struct layout)
    static final int OFFSET_ORDER_ID  = 0;   // long  (8 bytes)
    static final int OFFSET_PRICE     = 8;   // double (8 bytes)
    static final int OFFSET_QUANTITY  = 16;  // int   (4 bytes)
    static final int OFFSET_SIDE      = 20;  // byte  (1 byte)  'B'=66 'S'=83
    static final int ORDER_SIZE       = 21;  // total bytes per order

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Agrona UnsafeBuffer Demo ===\n");

        demoUnsafeBuffer();
        demoMpscQueue();
    }

    // ── 1. UnsafeBuffer: write/read a binary order message off-heap ──────────
    static void demoUnsafeBuffer() {
        System.out.println("--- UnsafeBuffer (off-heap, zero-GC binary encoding) ---");

        // Allocate 1MB of direct memory — lives OUTSIDE the Java heap
        // GC will never touch this memory
        UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(1024 * 1024));

        int offset = 0;

        // Write 10 orders into the buffer sequentially (like a ring buffer slot)
        for (int i = 0; i < 10; i++) {
            int pos = offset + i * ORDER_SIZE;
            buffer.putLong  (pos + OFFSET_ORDER_ID, 1000L + i);
            buffer.putDouble(pos + OFFSET_PRICE,    150.25 + i * 0.05);
            buffer.putInt   (pos + OFFSET_QUANTITY, 100 + i * 10);
            buffer.putByte  (pos + OFFSET_SIDE,     (byte)(i % 2 == 0 ? 'B' : 'S'));
        }

        System.out.println("Written 10 orders to off-heap buffer. Reading back:");

        for (int i = 0; i < 10; i++) {
            int pos = offset + i * ORDER_SIZE;
            long   id  = buffer.getLong  (pos + OFFSET_ORDER_ID);
            double px  = buffer.getDouble(pos + OFFSET_PRICE);
            int    qty = buffer.getInt   (pos + OFFSET_QUANTITY);
            char   side= (char) buffer.getByte(pos + OFFSET_SIDE);
            System.out.printf("  Order{id=%d, price=%.2f, qty=%d, side=%c}%n",
                    id, px, qty, side);
        }

        // Benchmark: how fast can we write/read off-heap?
        int ITERATIONS = 1_000_000;
        long start = System.nanoTime();
        for (int i = 0; i < ITERATIONS; i++) {
            buffer.putLong(0, i);
            buffer.putDouble(8, i * 1.001);
            buffer.getLong(0);
        }
        long elapsed = System.nanoTime() - start;
        System.out.printf("%nOff-heap R/W benchmark: %,d ops in %d ms  (~%.1f ns/op)%n%n",
                ITERATIONS, elapsed / 1_000_000, (double) elapsed / ITERATIONS);
    }

    // ── 2. ManyToOneConcurrentArrayQueue: lock-free MPSC queue ───────────────
    // Same concept as JCTools MpscArrayQueue but from the Agrona library
    static void demoMpscQueue() throws InterruptedException {
        System.out.println("--- ManyToOneConcurrentArrayQueue (MPSC, lock-free) ---");

        // MPSC = Multiple Producers, Single Consumer
        // Producers use CAS to claim slots; consumer reads without any sync
        ManyToOneConcurrentArrayQueue<String> queue =
                new ManyToOneConcurrentArrayQueue<>(4096);

        int producers   = 4;
        int perProducer = 25_000;
        int total       = producers * perProducer;
        AtomicLong received = new AtomicLong();

        long start = System.nanoTime();

        Thread[] producerThreads = new Thread[producers];
        for (int p = 0; p < producers; p++) {
            final int pid = p;
            producerThreads[p] = new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    while (!queue.offer("msg-" + pid + "-" + i)) Thread.onSpinWait();
                }
            }, "agrona-producer-" + p);
        }

        Thread consumer = new Thread(() -> {
            while (received.get() < total) {
                queue.drain(msg -> received.incrementAndGet());
                if (queue.isEmpty()) Thread.onSpinWait();
            }
        }, "agrona-consumer");

        consumer.start();
        for (Thread t : producerThreads) t.start();
        for (Thread t : producerThreads) t.join();
        consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n",
                total, ms, total / (ms / 1000.0));
    }
}
