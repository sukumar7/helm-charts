package com.modelfabric;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = "com.modelfabric")
public class ContentFilterTestApplication {
    public static void main(String[] args) {
        SpringApplication.run(ContentFilterTestApplication.class, args);
    }
}

