package com.example.threads.controller;

import com.example.threads.service.ConcurrencyService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/concurrency")
public class ConcurrencyController {

    private final ConcurrencyService service;

    public ConcurrencyController(ConcurrencyService service){
        this.service = service;
    }

    @GetMapping("/async")
    public String async() throws ExecutionException, InterruptedException {
        return service.runAsAsyncTask().get();
    }
}
