package com.relayhub;

import com.relayhub.config.RelayHubProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(RelayHubProperties.class)
public class RelayHubApplication {
    public static void main(String[] args) {
        SpringApplication.run(RelayHubApplication.class, args);
    }
}
