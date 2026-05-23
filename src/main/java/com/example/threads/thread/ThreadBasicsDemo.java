package com.example.threads.thread;

public class ThreadBasicsDemo {
    public static void main(String[] args) {
        Runnable task = () -> {
            System.out.println(
                    Thread.currentThread().getName() + " running"
            );
        };

        Thread t1 = new Thread(task, "worker-1");
        Thread t2 = new Thread(task, "worker-2");

        t1.start();
        t2.start();
    }
}
