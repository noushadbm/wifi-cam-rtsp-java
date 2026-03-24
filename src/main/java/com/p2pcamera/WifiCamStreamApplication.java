package com.p2pcamera;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class WifiCamStreamApplication {
    public static void main(String[] args) {
        SpringApplication.run(WifiCamStreamApplication.class, args);
    }
}
