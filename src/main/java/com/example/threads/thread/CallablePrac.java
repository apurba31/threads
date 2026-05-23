package com.example.threads.thread;

import java.util.concurrent.*;

public class CallablePrac implements Callable, Runnable{
    @Override
    public Object call() throws Exception {
        return null;
    }

    @Override
    public void run() {
        System.out.println("Thread running in Run");
    }

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        ExecutorService executor = Executors.newSingleThreadExecutor();

        Callable<Integer> task = () -> {
            int sum = 0;
            for(int i = 0; i < 1000_000; i++){
                sum +=i;
            }
            return sum;
        };
        Future<Integer> future = executor.submit(task);
        System.out.println("Result:" + future.get());
        executor.shutdown();
    }
}
