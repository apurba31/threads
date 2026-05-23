package com.example.threads.memory;

import java.util.ArrayList;
import java.util.List;

public class StaticCollectionLeak {

    private static final List<byte[]> cache = new ArrayList<>();

    public void addData(){
        cache.add(new byte[1024 * 1024]);
    }

    public static void main(String[] args) throws InterruptedException {
        StaticCollectionLeak leak = new StaticCollectionLeak();
/*        Runtime runtime = Runtime.getRuntime();

        for (int i = 1; i <= 1000; i++){
            leak.addData();

            if (i % 10 == 0) {
                long usedMemory = (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024);
                long totalMemory = runtime.totalMemory() / (1024 * 1024);
                System.out.printf("After %3d additions | Used: %4d MB | Total JVM: %4d MB | Cache size: %d items%n",
                        i, usedMemory, totalMemory, cache.size());
            }

            Thread.sleep(100);
        }
        System.out.println("\nNotice: memory keeps GROWING and never comes back down.");
        System.out.println("GC cannot collect these because 'cache' still holds references.");
    }*/
        Runtime runtime = Runtime.getRuntime();

        System.out.println("Starting leak demo...");
        System.out.printf("%-15s %-15s %-15s %-10s%n",
                "Iteration", "Used MB", "Max MB", "Cache Size");

        int i = 0;
        while (true) {  // run forever so JConsole can observe
            i++;
            cache.add(new byte[1024 * 1024]); // 1MB, held by static list — NEVER GC'd

            if (i % 5 == 0) {
                long used = (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024);
                long max = runtime.maxMemory() / (1024 * 1024);
                System.out.printf("%-15d %-15d %-15d %-10d%n", i, used, max, cache.size());
            }

            Thread.sleep(200);
        }
    }
}
