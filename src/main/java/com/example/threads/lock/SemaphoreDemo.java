package com.example.threads.lock;

import java.util.concurrent.Semaphore;

public class SemaphoreDemo {
    private final Semaphore semaphore = new Semaphore(3);

    public void access(String user) throws InterruptedException {
        semaphore.acquire();
        try{
            System.out.println(user + "entered");
            Thread.sleep(1000);
        } finally {
            System.out.println(user + "exiting");
            semaphore.release();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        SemaphoreDemo demo = new SemaphoreDemo();
        demo.access(String.valueOf(8));
    }

}
