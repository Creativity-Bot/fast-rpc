package com.fastrpc.example;

import com.fastrpc.registry.Registry;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.net.InetSocketAddress;

@SpringBootApplication
public class ProviderApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProviderApplication.class, args);
    }

    @Bean
    Registry registry() {
        return new Registry() {
            @Override
            public void registerService(String applicationName, InetSocketAddress hostAndPort) {
            }

            @Override
            public void shutdown() {
            }
        };
    }
}
