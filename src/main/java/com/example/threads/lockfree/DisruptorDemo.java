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
