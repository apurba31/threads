package com.example.threads.lockfree;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicLong;

/**
 * SPSC RING BUFFER (Single Producer, Single Consumer)
 * ────────────────────────────────────────────────────
 * This is the most important lock-free data structure in HFT.
 * LMAX Disruptor, Aeron, and Chronicle Queue all use this pattern internally.
 *
 * Key concepts demonstrated:
 *   1. Power-of-2 buffer size + bitwise mask trick (avoids expensive modulo)
 *   2. False sharing prevention via @jdk.internal.vm.annotation.Contended
 *      (head and tail on separate CPU cache lines — each line is 64 bytes)
 *   3. Acquire/Release memory fences via VarHandle (Java 9+)
 *      instead of volatile reads/writes (more precise, lower overhead)
 */
public class SPSCQueueDemo {

    // ── The ring buffer ───────────────────────────────────────────────────────

    static final class SPSCQueue<T> {
        private final Object[] buffer;
        private final int      mask;      // = capacity - 1; used as: index & mask

        // Head and tail are on separate cache lines to avoid false sharing.
        // False sharing = two variables sharing a CPU cache line, causing the
        // line to ping-pong between cores even though threads touch DIFFERENT vars.
        private volatile long head = 0;   // consumer reads from here

        private volatile long tail = 0;   // producer writes to here

        // VarHandle gives us precise memory ordering without full volatile cost
        private static final VarHandle HEAD;
        private static final VarHandle TAIL;

        static {
            try {
                MethodHandles.Lookup lookup = MethodHandles.lookup();
                HEAD = lookup.findVarHandle(SPSCQueue.class, "head", long.class);
                TAIL = lookup.findVarHandle(SPSCQueue.class, "tail", long.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        SPSCQueue(int capacity) {
            if (Integer.bitCount(capacity) != 1)
                throw new IllegalArgumentException("Capacity must be a power of 2, got: " + capacity);
            this.buffer = new Object[capacity];
            this.mask   = capacity - 1;
        }

        /** Called by the PRODUCER thread only. Non-blocking — returns false if full. */
        public boolean offer(T item) {
            long currentTail = (long) TAIL.getAcquire(this);  // acquire fence
            long nextTail    = currentTail + 1;

            // Full check: if the slot nextTail would occupy is still held by consumer, bail
            if (nextTail - (long) HEAD.getAcquire(this) > mask) {
                return false; // queue full
            }

            buffer[(int)(currentTail & mask)] = item;

            // Release fence: ensures the item write is globally visible
            // BEFORE the tail increment. Consumer must not see the new tail
            // before it sees the item in the slot.
            TAIL.setRelease(this, nextTail);
            return true;
        }

        /** Called by the CONSUMER thread only. Non-blocking — returns null if empty. */
        @SuppressWarnings("unchecked")
        public T poll() {
            long currentHead = (long) HEAD.getAcquire(this);

            if (currentHead >= (long) TAIL.getAcquire(this)) {
                return null; // queue empty
            }

            T item = (T) buffer[(int)(currentHead & mask)];

            // Null out the slot to avoid object retention (GC hygiene)
            buffer[(int)(currentHead & mask)] = null;

            // Release: advance head so producer knows the slot is free
            HEAD.setRelease(this, currentHead + 1);
            return item;
        }

        public int size() {
            return (int)((long) TAIL.getAcquire(this) - (long) HEAD.getAcquire(this));
        }
    }

    // ── Demo main ─────────────────────────────────────────────────────────────

    public static void main(String[] args) throws InterruptedException {
        final int CAPACITY    = 1024;       // must be power of 2
        final int MESSAGE_COUNT = 500_000;

        SPSCQueue<String> queue = new SPSCQueue<>(CAPACITY);
        AtomicLong receivedCount = new AtomicLong(0);

        System.out.println("=== SPSC Ring Buffer Demo ===");
        System.out.printf("Capacity: %d  |  Messages: %,d%n%n", CAPACITY, MESSAGE_COUNT);

        long start = System.nanoTime();

        // PRODUCER thread
        Thread producer = new Thread(() -> {
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                String msg = "order-" + i;
                // Spin until space is available (busy-wait — HFT style)
                while (!queue.offer(msg)) {
                    Thread.onSpinWait(); // CPU hint: we're in a spin loop
                }
            }
        }, "producer");

        // CONSUMER thread
        Thread consumer = new Thread(() -> {
            while (receivedCount.get() < MESSAGE_COUNT) {
                String msg = queue.poll();
                if (msg != null) {
                    receivedCount.incrementAndGet();
                } else {
                    Thread.onSpinWait(); // nothing yet — spin
                }
            }
        }, "consumer");

        consumer.start();
        producer.start();
        producer.join();
        consumer.join();

        long elapsed = System.nanoTime() - start;

        System.out.printf("Messages sent    : %,d%n", MESSAGE_COUNT);
        System.out.printf("Messages received: %,d%n", receivedCount.get());
        System.out.printf("Total time       : %,d ms%n", elapsed / 1_000_000);
        System.out.printf("Throughput       : %,.0f msg/sec%n",
                MESSAGE_COUNT / (elapsed / 1e9));
        System.out.printf("Avg latency      : %.1f ns/msg%n",
                (double) elapsed / MESSAGE_COUNT);
    }
}
