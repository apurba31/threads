package com.example.threads.lockfree;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * LOCK-FREE COUNTER DEMO
 * ──────────────────────
 * Compare with:
 *   - RaceConditionDemo   → broken (no sync)
 *   - SynchronizedCounter → correct but uses OS mutex
 *   - THIS FILE           → correct AND lock-free (CPU CAS instruction only)
 *
 * Key classes:
 *   AtomicLong  – single CAS, best for low-contention counters
 *   LongAdder   – striped cells, best for HIGH-contention counters (many threads)
 */
public class AtomicCounterDemo {

    // AtomicLong uses a single memory location + CAS (Compare-And-Swap)
    // The JVM maps this to a single LOCK CMPXCHG CPU instruction — no kernel call.
    static final AtomicLong atomicCounter = new AtomicLong(0);

    // LongAdder maintains a cell per thread to reduce contention,
    // then sums them on read. Perfect when writes >> reads.
    static final LongAdder adderCounter = new LongAdder();

    public static void main(String[] args) throws InterruptedException {
        final int THREADS    = 8;
        final int OPS_EACH   = 1_000_000;

        System.out.println("=== AtomicCounterDemo ===");
        System.out.println("Threads: " + THREADS + "  |  Ops each: " + OPS_EACH);
        System.out.println();

        // ── AtomicLong benchmark ──────────────────────────────────────────────
        atomicCounter.set(0);
        Thread[] atomicThreads = new Thread[THREADS];
        long start = System.nanoTime();

        for (int i = 0; i < THREADS; i++) {
            atomicThreads[i] = new Thread(() -> {
                for (int j = 0; j < OPS_EACH; j++) {
                    // compareAndSet loop — the canonical lock-free pattern:
                    // 1. Read current value
                    // 2. Compute desired value
                    // 3. CAS: swap only if nobody changed it underneath us
                    // 4. If CAS failed, retry (spin) — no kernel, no park
                    atomicCounter.incrementAndGet();
                }
            }, "atomic-worker-" + i);
            atomicThreads[i].start();
        }
        for (Thread t : atomicThreads) t.join();
        long atomicTime = System.nanoTime() - start;

        System.out.printf("AtomicLong  result : %,d (expected %,d)%n",
                atomicCounter.get(), (long) THREADS * OPS_EACH);
        System.out.printf("AtomicLong  time   : %,d ms%n%n", atomicTime / 1_000_000);

        // ── LongAdder benchmark ───────────────────────────────────────────────
        adderCounter.reset();
        Thread[] adderThreads = new Thread[THREADS];
        start = System.nanoTime();

        for (int i = 0; i < THREADS; i++) {
            adderThreads[i] = new Thread(() -> {
                for (int j = 0; j < OPS_EACH; j++) {
                    adderCounter.increment(); // writes to a thread-local cell — near zero contention
                }
            }, "adder-worker-" + i);
            adderThreads[i].start();
        }
        for (Thread t : adderThreads) t.join();
        long adderTime = System.nanoTime() - start;

        System.out.printf("LongAdder   result : %,d (expected %,d)%n",
                adderCounter.sum(), (long) THREADS * OPS_EACH);
        System.out.printf("LongAdder   time   : %,d ms%n%n", adderTime / 1_000_000);

        System.out.printf("LongAdder speedup vs AtomicLong: %.2fx%n",
                (double) atomicTime / adderTime);

        // ── Manual CAS loop — showing the raw primitive ───────────────────────
        System.out.println("\n--- Manual CAS example (one operation) ---");
        AtomicLong val = new AtomicLong(100);
        long expected = 100L;
        long desired  = 200L;
        boolean swapped = val.compareAndSet(expected, desired);
        System.out.printf("CAS(%d → %d) succeeded: %b  |  value now: %d%n",
                expected, desired, swapped, val.get());

        // Second attempt fails because value is now 200, not 100
        swapped = val.compareAndSet(expected, desired);
        System.out.printf("CAS(%d → %d) succeeded: %b  |  value now: %d%n",
                expected, desired, swapped, val.get());
    }
}
