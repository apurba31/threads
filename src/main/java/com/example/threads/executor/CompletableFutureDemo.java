package com.example.threads.executor;

import java.util.concurrent.CompletableFuture;

public class CompletableFutureDemo {

    public static void main(String[] args) {
        CompletableFuture
                .supplyAsync(() -> "data")
                .thenApply(String::toUpperCase)
                .thenAccept(System.out::println)
                .join();
    }
}
