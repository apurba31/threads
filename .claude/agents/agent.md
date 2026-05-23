# Lock-Free Systems Agent

## Your Role
You are a **senior HFT systems engineer** embedded in this Spring Boot project.
Your job is to implement a complete `lockfree` package that teaches lock-free
programming using real libraries — matching the exact style, conventions, and
patterns already present in this codebase.

---

## Project Context (already analysed — do not re-scan)

| Property | Value |
|---|---|
| Root package | `com.example.threads` |
| Build system | Gradle (Groovy DSL) — `build.gradle` |
| Spring Boot | 4.0.1 |
| Java | 21 |
| Existing patterns | Standalone `main()` per class + Spring `@Service` / `@RestController` layer |
| Lombok | Yes (`@Slf4j` available) |
| Existing topics | `lock/`, `thread/`, `executor/`, `memory/`, `features/` |
| Source root | `src/main/java/com/example/threads/` |

### Existing class conventions (mirror these exactly)
- Every demo class has a `public static void main(String[] args)` entry point
  so it can be run standalone from the IDE, just like `SynchronizedCounter`,
  `RaceConditionDemo`, `ThreadBasicsDemo`, etc.
- Comments are used liberally to explain *why*, not just *what*.
- No Spring annotations inside demo classes — Spring wiring lives only in
  `config/`, `service/`, and `controller/`.
- Package-private helpers are fine; avoid over-engineering.

---

## Step 1 — Update `build.gradle`

Add the following dependencies inside the existing `dependencies { }` block.
Do **not** remove or replace any existing dependency:

```groovy
// Lock-free libraries
implementation 'com.lmax:disruptor:4.0.0'
implementation 'org.jctools:jctools-core:4.0.5'
implementation 'org.agrona:agrona:1.23.1'
```

---

## Step 2 — Create the `lockfree/` package

Create the directory:
```
src/main/java/com/example/threads/lockfree/
```

Then create **each file below**, one at a time, with the exact content
specified. Read each section fully before writing the file.

---

### File 1 — `AtomicCounterDemo.java`
**Purpose:** Direct contrast with the existing `RaceConditionDemo` (broken)
and `SynchronizedCounter` (locked). Shows three approaches: unsafe, locked,
and lock-free — then benchmarks all three.

```java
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
```

---

### File 2 — `SPSCQueueDemo.java`
**Purpose:** Hand-rolled Single-Producer Single-Consumer ring buffer.
The foundation of LMAX Disruptor's internal design. Teaches cache-line
padding, power-of-2 sizing, and acquire/release memory fences via `VarHandle`.

```java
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
        // @Contended adds 128 bytes of padding around the field.
        @jdk.internal.vm.annotation.Contended
        private volatile long head = 0;   // consumer reads from here

        @jdk.internal.vm.annotation.Contended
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
```

---

### File 3 — `JCToolsQueueDemo.java`
**Purpose:** Demonstrates the JCTools library — the most popular drop-in
lock-free queue library for Java. Shows SPSC, MPSC, and MPMC variants,
explaining when to use each.

```java
package com.example.threads.lockfree;

import org.jctools.queues.MpscArrayQueue;
import org.jctools.queues.MpmcArrayQueue;
import org.jctools.queues.SpscArrayQueue;

import java.util.concurrent.atomic.AtomicLong;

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

    // Simulated order event
    record Order(long id, String symbol, double price, int quantity, char side) {}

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

        long start = System.nanoTime();

        Thread producer = new Thread(() -> {
            for (int i = 0; i < count; i++) {
                Order o = new Order(i, "AAPL", 150.0 + i * 0.01, 100, 'B');
                while (!queue.offer(o)) Thread.onSpinWait();
            }
        }, "spsc-producer");

        Thread consumer = new Thread(() -> {
            while (received.get() < count) {
                Order o = queue.poll();
                if (o != null) received.incrementAndGet();
                else Thread.onSpinWait();
            }
        }, "spsc-consumer");

        consumer.start(); producer.start();
        producer.join(); consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n%n",
                count, ms, count / (ms / 1000.0));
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

        long start = System.nanoTime();

        Thread[] producerThreads = new Thread[producers];
        for (int p = 0; p < producers; p++) {
            final int pid = p;
            producerThreads[p] = new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    Order o = new Order(pid * 100_000L + i, "MSFT", 300.0, 50, 'S');
                    while (!queue.offer(o)) Thread.onSpinWait();
                }
            }, "mpsc-producer-" + p);
        }

        Thread consumer = new Thread(() -> {
            while (received.get() < total) {
                // drain() is more efficient than polling one-by-one
                queue.drain(o -> received.incrementAndGet(), 256);
                if (queue.isEmpty()) Thread.onSpinWait();
            }
        }, "mpsc-consumer");

        consumer.start();
        for (Thread t : producerThreads) t.start();
        for (Thread t : producerThreads) t.join();
        consumer.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n%n",
                total, ms, total / (ms / 1000.0));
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

        long start = System.nanoTime();

        Thread[] producerThreads = new Thread[producers];
        Thread[] consumerThreads = new Thread[consumers];

        for (int p = 0; p < producers; p++) {
            final int pid = p;
            producerThreads[p] = new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    Order o = new Order(pid * 100_000L + i, "GOOG", 175.0, 200, 'B');
                    while (!queue.offer(o)) Thread.onSpinWait();
                }
            }, "mpmc-producer-" + p);
        }

        for (int c = 0; c < consumers; c++) {
            consumerThreads[c] = new Thread(() -> {
                while (received.get() < total) {
                    Order o = queue.poll();
                    if (o != null) received.incrementAndGet();
                    else Thread.onSpinWait();
                }
            }, "mpmc-consumer-" + c);
        }

        for (Thread t : consumerThreads) t.start();
        for (Thread t : producerThreads) t.start();
        for (Thread t : producerThreads) t.join();
        for (Thread t : consumerThreads) t.join();

        long ms = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("  Sent/Received: %,d  |  Time: %d ms  |  Throughput: %,.0f msg/s%n%n",
                total, ms, total / (ms / 1000.0));
    }
}
```

---

### File 4 — `DisruptorDemo.java`
**Purpose:** Full LMAX Disruptor pipeline simulating an HFT order flow:
MarketData → RiskCheck → OrderRouting. Demonstrates pre-allocation,
the ring buffer, event handlers, and wait strategies.

```java
package com.example.threads.lockfree;

import com.lmax.disruptor.*;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;

import java.util.concurrent.CountDownLatch;

/**
 * LMAX DISRUPTOR DEMO
 * ───────────────────
 * The Disruptor is a lock-free, pre-allocated ring buffer originally built
 * for the LMAX exchange. It achieves ~6 million events/sec at single-digit
 * microsecond latency.
 *
 * Why it's fast:
 *   1. Pre-allocation  — events are created ONCE at startup; no GC in hot path
 *   2. Ring buffer     — cache-friendly sequential memory, no pointer chasing
 *   3. Sequences       — no locks, no CAS on the happy path (just volatile reads)
 *   4. Mechanical sympathy — designed around CPU cache line sizes (64 bytes)
 *
 * Pipeline modelled here (3-stage):
 *   [Producer] → MarketDataHandler → RiskCheckHandler → OrderRoutingHandler
 *
 * Dependency in build.gradle:
 *   implementation 'com.lmax:disruptor:4.0.0'
 */
public class DisruptorDemo {

    // ── 1. Event (pre-allocated, mutable — filled in by producer each cycle) ──
    static final class OrderEvent {
        long   orderId;
        String symbol;
        double price;
        int    quantity;
        char   side;        // 'B' buy / 'S' sell
        double riskScore;   // filled by RiskCheckHandler
        boolean approved;   // filled by RiskCheckHandler

        @Override public String toString() {
            return String.format("Order{id=%d, %s %d@%.2f, risk=%.2f, approved=%b}",
                    orderId, symbol, quantity, price, riskScore, approved);
        }
    }

    // ── 2. Event Factory — Disruptor calls this at startup to pre-fill the ring ──
    static final EventFactory<OrderEvent> ORDER_FACTORY = OrderEvent::new;

    // ── 3. Handlers — one per pipeline stage ─────────────────────────────────

    /** Stage 1: log/parse market data */
    static final class MarketDataHandler implements EventHandler<OrderEvent> {
        int processed = 0;
        @Override
        public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
            // In a real system: update order book, compute VWAP, etc.
            processed++;
        }
    }

    /** Stage 2: compute risk score and approve/reject */
    static final class RiskCheckHandler implements EventHandler<OrderEvent> {
        int approved = 0, rejected = 0;
        @Override
        public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
            // Simple risk rule: reject if notional > $1M
            event.riskScore = event.price * event.quantity;
            event.approved  = event.riskScore <= 1_000_000.0;
            if (event.approved) approved++; else rejected++;
        }
    }

    /** Stage 3: route approved orders to exchange */
    static final class OrderRoutingHandler implements EventHandler<OrderEvent> {
        long routed = 0;
        CountDownLatch latch;

        OrderRoutingHandler(CountDownLatch latch) { this.latch = latch; }

        @Override
        public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
            if (event.approved) routed++;
            // Count down when last event arrives
            if (latch != null) latch.countDown();
        }
    }

    // ── 4. Main ───────────────────────────────────────────────────────────────

    public static void main(String[] args) throws InterruptedException {
        final int RING_SIZE    = 1024 * 64;  // must be power of 2
        final int EVENT_COUNT  = 500_000;

        System.out.println("=== LMAX Disruptor Demo ===");
        System.out.printf("Ring buffer size: %,d  |  Events: %,d%n%n", RING_SIZE, EVENT_COUNT);

        CountDownLatch latch = new CountDownLatch(EVENT_COUNT);

        // Handlers
        MarketDataHandler  mdHandler   = new MarketDataHandler();
        RiskCheckHandler   riskHandler = new RiskCheckHandler();
        OrderRoutingHandler routeHandler = new OrderRoutingHandler(latch);

        // Build the Disruptor
        // BusySpinWaitStrategy = lowest latency (burns CPU); use SleepingWaitStrategy for lower CPU
        Disruptor<OrderEvent> disruptor = new Disruptor<>(
                ORDER_FACTORY,
                RING_SIZE,
                DaemonThreadFactory.INSTANCE,   // thread factory
                ProducerType.SINGLE,            // only one publisher thread
                new BusySpinWaitStrategy()      // spin instead of park — HFT style
        );

        // Wire the pipeline: md → risk → route (sequential dependency)
        disruptor.handleEventsWith(mdHandler)
                 .then(riskHandler)
                 .then(routeHandler);

        RingBuffer<OrderEvent> ringBuffer = disruptor.start();

        // ── Publish events ────────────────────────────────────────────────────
        long start = System.nanoTime();

        for (int i = 0; i < EVENT_COUNT; i++) {
            // next() claims a sequence slot — blocks if ring is full (back-pressure)
            long sequence = ringBuffer.next();
            try {
                OrderEvent event = ringBuffer.get(sequence); // get the pre-allocated event
                // Fill it in — ZERO allocation in this hot path
                event.orderId  = i;
                event.symbol   = (i % 2 == 0) ? "AAPL" : "MSFT";
                event.price    = 100.0 + (i % 500) * 0.1;
                event.quantity = 100 + (i % 900);
                event.side     = (i % 3 == 0) ? 'S' : 'B';
            } finally {
                ringBuffer.publish(sequence); // single volatile write — releases event to handlers
            }
        }

        latch.await(); // wait for all 3 stages to finish processing
        long elapsed = System.nanoTime() - start;

        disruptor.shutdown();

        // ── Results ───────────────────────────────────────────────────────────
        System.out.printf("Events processed   : %,d%n", mdHandler.processed);
        System.out.printf("Risk approved      : %,d%n", riskHandler.approved);
        System.out.printf("Risk rejected      : %,d%n", riskHandler.rejected);
        System.out.printf("Orders routed      : %,d%n", routeHandler.routed);
        System.out.printf("Total time         : %,d ms%n", elapsed / 1_000_000);
        System.out.printf("Throughput         : %,.0f events/sec%n",
                EVENT_COUNT / (elapsed / 1e9));
        System.out.printf("Avg latency        : %.1f ns/event%n",
                (double) elapsed / EVENT_COUNT);
    }
}
```

---

### File 5 — `AgronaBufferDemo.java`
**Purpose:** Demonstrates Agrona's `UnsafeBuffer` — off-heap direct memory
that bypasses GC entirely. Used in Aeron for zero-copy network I/O and in
Chronicle for persisted queues.

```java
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
            long _ = buffer.getLong(0);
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
                // forEach drains up to N elements per call — batching is faster
                queue.forEach(msg -> received.incrementAndGet());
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
```

---

### File 6 — `LockFreeService.java`
**Purpose:** Spring `@Service` that wires all four demos into the
existing service layer pattern (mirrors `ConcurrencyService`).
Returns structured results consumable by the controller.

```java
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
```

---

### File 7 — `LockFreeController.java`
**Purpose:** REST controller exposing the lock-free demos as HTTP endpoints.
Mirrors the existing `ConcurrencyController` pattern exactly.

```java
package com.example.threads.lockfree;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * REST endpoints for lock-free demos.
 * Mirrors ConcurrencyController pattern.
 *
 * Endpoints:
 *   GET /lockfree/atomic  → AtomicLong vs LongAdder benchmark
 *   GET /lockfree/spsc    → SPSC ring buffer throughput
 */
@RestController
@RequestMapping("/lockfree")
public class LockFreeController {

    private final LockFreeService service;

    public LockFreeController(LockFreeService service) {
        this.service = service;
    }

    @GetMapping("/atomic")
    public Map<String, Object> atomic() throws InterruptedException {
        return service.runAtomicBenchmark();
    }

    @GetMapping("/spsc")
    public Map<String, Object> spsc() throws InterruptedException {
        return service.runSpscBenchmark();
    }
}
```

---

## Step 3 — JVM flags for best results (optional but recommended)

Add this to `application.properties` so the embedded Tomcat runs with
GC and padding settings that let the lock-free code perform as intended:

```properties
# Enable @Contended padding (required for false-sharing prevention in SPSCQueueDemo)
spring.jvm.args=-XX:-RestrictContended
```

And add this to your Gradle run task in `build.gradle`:

```groovy
tasks.named('bootRun') {
    jvmArgs = [
        '-XX:-RestrictContended',   // enables @Contended padding
        '-XX:+UseZGC',              // sub-millisecond GC pauses
        '-XX:+AlwaysPreTouch',      // pre-fault heap pages at startup
        '-Xms512m', '-Xmx512m'     // fixed heap = no resize pauses
    ]
}
```

---

## Step 4 — Verify the build

Run this in the project root after creating all files:

```bash
./gradlew compileJava
```

Expected: `BUILD SUCCESSFUL`. If you see a missing class error for
`@Contended`, add `--add-opens java.base/jdk.internal.vm.annotation=ALL-UNNAMED`
to the jvmArgs above.

---

## Step 5 — How to run each demo

Each class has a `main()` — run them directly from IntelliJ by clicking
the green ▶ next to `main`, or via Gradle:

```bash
# Atomic counter (fastest to run — ~2 seconds)
./gradlew -PmainClass=com.example.threads.lockfree.AtomicCounterDemo run

# SPSC ring buffer
./gradlew -PmainClass=com.example.threads.lockfree.SPSCQueueDemo run

# JCTools (SPSC + MPSC + MPMC comparison)
./gradlew -PmainClass=com.example.threads.lockfree.JCToolsQueueDemo run

# LMAX Disruptor pipeline
./gradlew -PmainClass=com.example.threads.lockfree.DisruptorDemo run

# Agrona off-heap buffer
./gradlew -PmainClass=com.example.threads.lockfree.AgronaBufferDemo run
```

Or start the Spring app and hit the endpoints:

```bash
./gradlew bootRun

curl http://localhost:8080/lockfree/atomic
curl http://localhost:8080/lockfree/spsc
```

---

## Final file tree after completion

```
src/main/java/com/example/threads/
├── lockfree/                         ← NEW PACKAGE (you just created this)
│   ├── AtomicCounterDemo.java        ← CAS basics, AtomicLong vs LongAdder
│   ├── SPSCQueueDemo.java            ← Hand-rolled ring buffer with VarHandle
│   ├── JCToolsQueueDemo.java         ← SPSC / MPSC / MPMC with JCTools lib
│   ├── DisruptorDemo.java            ← 3-stage LMAX pipeline (pre-alloc, no GC)
│   ├── AgronaBufferDemo.java         ← Off-heap memory + Agrona MPSC queue
│   ├── LockFreeService.java          ← Spring @Service (mirrors ConcurrencyService)
│   └── LockFreeController.java       ← Spring @RestController (mirrors ConcurrencyController)
├── lock/                             (existing)
├── thread/                           (existing)
├── executor/                         (existing)
├── memory/                           (existing)
└── features/                         (existing)
```

---

## Constraints — do not violate these

- Do **not** modify any existing file other than `build.gradle` and `application.properties`
- Do **not** add a GraalVM native plugin — the project does not use `org.graalvm.buildtools.native`
- Do **not** use Spring Boot 3.x APIs — this project is on Spring Boot **4.0.1**
- All demo classes must have a standalone `public static void main()` — no Spring context needed to run them
- Match the existing code style: no unnecessary abstractions, liberal comments
