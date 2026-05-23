package com.example.threads.executor;

import java.util.concurrent.*;

public class ExecutorDemo {
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        ExecutorService pool = Executors.newFixedThreadPool(4);

        Callable<String> task = () -> {
            Thread.sleep(500);
            return Thread.currentThread().getName();
        };

        Future<String> f1 = pool.submit(task);
        Future<String> f2 = pool.submit(task);

        System.out.println(f1.get());
        System.out.println(f2.get());

        pool.shutdown();
    }
}
