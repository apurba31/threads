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
