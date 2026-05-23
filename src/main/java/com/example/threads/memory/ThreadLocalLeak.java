package com.example.threads.memory;

public class ThreadLocalLeak {

    //Thread local holds per-thread data
    private static final ThreadLocal<byte[]> threadData =
            ThreadLocal.withInitial(() -> new byte[1024 * 1024]);

    //Simulates what happens in Tomcat
    public static void main(String[] args) throws InterruptedException {

        //Simulate thread pool with 5 user threads
        Thread[] threadPool = new Thread[5];

        for (int t = 0; t < 5; t++) {
            threadPool[t] = new Thread(() -> {
                for (int req = 0; req < 1000; req++) {
                    handleRequest(); // simulates 1000 requests on same thread
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                    }
                }
            });
            threadPool[t].start();
        }
        // Monitor memory
        Runtime runtime = Runtime.getRuntime();
        for (int i = 0; i < 50; i++) {
            Thread.sleep(500);
            long used = (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024);
            System.out.printf("Time: %3ds | Used: %4d MB%n", i, used);
        }
    }
    static void handleRequest() {
        // LEAK: get() initializes 1MB if not present
        // but thread is reused → ThreadLocal NEVER gets GC'd
        byte[] data = threadData.get();
        data[0] = 1; // use it
        // threadData.remove() ← MISSING! This is the leak
    }
}