package com.tapdata.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@org.springframework.scheduling.annotation.EnableScheduling
@SpringBootApplication
public class TapdataServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(TapdataServerApplication.class, args);
    }
}
