package com.example.threads.service;

import com.example.threads.config.ExecutorConfig;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

@Service
public class ConcurrencyService {

    private final ExecutorService executor;

    public ConcurrencyService(ExecutorService executor){
        this.executor = executor;
    }

    public Future<String> runAsAsyncTask(){
        return executor.submit(() -> {
            Thread.sleep(500);
            return Thread.currentThread().getName();
        });
    }
}
