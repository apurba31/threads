package com.example.threads.lock;

public class SynchronizedCounter {

    private int counter = 0;

    public synchronized void increment(){
        counter++;
    }

    public synchronized int get(){
        return counter;
    }

    public static void main(String[] args) throws InterruptedException {
        SynchronizedCounter synchronizedCounter = new SynchronizedCounter();
        Runnable task = () -> {
            for(int i = 0; i < 100_000; i++){
                synchronizedCounter.increment();
            }
        };

        Thread t1 = new Thread(task);
        Thread t2 = new Thread(task);

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        System.out.println(synchronizedCounter.get());
    }
}
