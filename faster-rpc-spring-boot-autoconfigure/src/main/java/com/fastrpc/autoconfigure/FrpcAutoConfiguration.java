package com.fastrpc.autoconfigure;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.config.ServiceMap;
import com.fastrpc.config.ServiceRateLimiter;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.discovery.impl.ZkDiscovery;
import com.fastrpc.loadbalancer.LoadBalancer;
import com.fastrpc.loadbalancer.impl.RoundRobinLoadBalancer;
import com.fastrpc.registry.Registry;
import com.fastrpc.registry.impl.ZKRegistry;
import com.fastrpc.server.impl.NettyServer;
import com.fastrpc.transport.Transport;
import com.fastrpc.transport.impl.NettyClientTransport;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.util.concurrent.TimeUnit;

@AutoConfiguration
@ConditionalOnClass(NettyServer.class)
@EnableConfigurationProperties(FrpcProperties.class)
public class FrpcAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public ServiceMap serviceMap() {
        return new ServiceMap();
    }

    @Bean
    @ConditionalOnMissingBean
    public ServiceRateLimiter serviceRateLimiter() {
        return new ServiceRateLimiter();
    }

    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "fastrpc.registry", name = "address")
    public Registry registry(FrpcProperties properties) {
        return new ZKRegistry(properties.getRegistry().getAddress());
    }

    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "fastrpc.discovery", name = "address")
    public ServiceDiscovery serviceDiscovery(FrpcProperties properties) {
        return new ZkDiscovery(properties.getDiscovery().getAddress());
    }

    @Bean
    @ConditionalOnMissingBean
    public Transport transport() {
        return new NettyClientTransport();
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "fastrpc", name = "load-balance")
    public LoadBalancer loadBalancer(FrpcProperties properties) {
        String loadBalance = properties.getLoadBalance();
        switch (loadBalance) {
            case "round-robin":
                return new RoundRobinLoadBalancer();
            default:
                throw new IllegalStateException("Unsupported load balancer: " + properties.getLoadBalance());
        }
    }

    /**
     * Shared settings for the per-node circuit breakers created by every client proxy.
     */
    @Bean
    @ConditionalOnMissingBean
    public CircuitBreakerConfig circuitBreakerConfig(FrpcProperties properties) {
        FrpcProperties.CircuitBreaker circuitBreaker = properties.getCircuitBreaker();
        return CircuitBreakerConfig.custom()
                .failureRateThreshold(circuitBreaker.getFailureRateThreshold())
                .slidingWindowSize(circuitBreaker.getSlidingWindowSize())
                .minimumNumberOfCalls(circuitBreaker.getMinimumNumberOfCalls())
                .permittedNumberOfCallsInHalfOpenState(circuitBreaker.getPermittedNumberOfCallsInHalfOpenState())
                .waitDurationInOpenState(circuitBreaker.getWaitDurationInOpenState())
                .build();
    }


    @Bean
    @ConditionalOnMissingBean
    public FrpcClientBeanPostProcessor frpcClientBeanPostProcessor(Transport transport,
                                                                   ObjectProvider<ServiceDiscovery> discovery,
                                                                   ObjectProvider<LoadBalancer> loadBalancer,
                                                                   CircuitBreakerConfig circuitBreakerConfig,
                                                                   FrpcProperties properties) {
        return new FrpcClientBeanPostProcessor(transport, discovery.getIfAvailable(),
                loadBalancer.getIfAvailable(), circuitBreakerConfig, properties);
    }

    @Bean
    @ConditionalOnMissingBean
    public FrpcServiceBeanPostProcessor frpcServiceBeanPostProcessor(ServiceMap serviceMap,
                                                                     ServiceRateLimiter serviceRateLimiter,
                                                                     FrpcProperties properties) {
        FrpcProperties.RateLimit rateLimit = properties.getRateLimit();
        return new FrpcServiceBeanPostProcessor(serviceMap, serviceRateLimiter,
                rateLimit.getPermitsPerSecond(), rateLimit.getCapacity());
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "fastrpc.server", name = "enabled", havingValue = "true")
    static class ServerConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public NettyServer nettyServer(FrpcProperties properties, ServiceMap serviceMap,
                                       ServiceRateLimiter serviceRateLimiter, Registry registry) {
            FrpcProperties.Server server = properties.getServer();
            return new NettyServer(server.getName(), server.getWorkerThreads(), server.getHandlerThreads(), server.getServiceThreads(),
                    serviceMap, serviceRateLimiter, registry, server.getIp(), server.getPort(),
                    server.getReadIdleSeconds(), server.getWriteIdleSeconds(), TimeUnit.SECONDS);
        }

        @Bean
        public FrpcServerLifecycle frpcServerLifecycle(NettyServer nettyServer) {
            return new FrpcServerLifecycle(nettyServer);
        }
    }
}
