package com.fastrpc.proxy;

import com.fastrpc.circuitbreaker.CircuitBreaker;
import com.fastrpc.circuitbreaker.CircuitBreakerStateMachine;
import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.exception.CallNotPermittedException;
import com.fastrpc.exception.ConnectException;
import com.fastrpc.exception.TimeoutException;
import com.fastrpc.exception.WriteFailureException;
import com.fastrpc.functions.CheckedSupplier;
import com.fastrpc.loadbalancer.LoadBalancer;
import com.fastrpc.transport.Transport;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class DiscoverStub implements InvocationHandler {
    private static final int MAX_ATTEMPTS = 3;
    private static final int BACKOFF_PERIOD = 1;
    private static final int BACKOFF_MULTIPLIER = 2;

    private Class<?> target;
    private String serviceName;
    private ServiceDiscovery discovery;
    private LoadBalancer loadBalancer;
    private Transport transport;
    private CircuitBreakerConfig circuitBreakerConfig;
    private ConcurrentHashMap<String, CircuitBreakerStateMachine> circuitBreakerMap;


    public DiscoverStub(Class<?> target, String serviceName, LoadBalancer loadBalancer, ServiceDiscovery discovery, Transport transport, CircuitBreakerConfig circuitBreakerConfig) {
        this.target = target;
        this.serviceName = serviceName;
        this.loadBalancer = loadBalancer;
        this.discovery = discovery;
        this.transport = transport;
        this.circuitBreakerConfig = circuitBreakerConfig != null ? circuitBreakerConfig : CircuitBreakerConfig.ofDefaults();
        this.circuitBreakerMap = new ConcurrentHashMap<>();
    }

    public Object createProxy() {
        return Proxy.newProxyInstance(target.getClassLoader(), new Class[]{target}, this);
    }


    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "equals" -> proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                case "toString" -> target.getName() + " proxy";
                default -> throw new UnsupportedOperationException(method.getName());
            };
        }

        long backoffSeconds = BACKOFF_PERIOD;

        // keep record of used nodes
        List<InetSocketAddress> invoked = new ArrayList<>(MAX_ATTEMPTS);

        // nodes whose circuit breaker rejected this call
        Set<InetSocketAddress> rejected = new HashSet<>();

        for (int attempt = 1; ;) {

            // 1. get the latest endpoints from service discovery
            List<InetSocketAddress> publishedList = discovery.getAddresses(serviceName);
            List<InetSocketAddress> candidates = publishedList == null || rejected.isEmpty()
                    ? publishedList
                    : publishedList.stream().filter(node -> !rejected.contains(node)).toList();

            // 2. select address from load balancer
            InetSocketAddress address = loadBalancer.select(target.getName(), candidates);

            // 3. search circuit breaker by ip and port
            CircuitBreakerStateMachine circuitBreaker = circuitBreakerMap.computeIfAbsent(address.getHostString() + ":" + address.getPort(), (k) -> new CircuitBreakerStateMachine(k, circuitBreakerConfig));

            // 4. decorate transport layer with circuit breaker layer
            CheckedSupplier checkedSupplier = CircuitBreaker.decorateCheckedRunnable(circuitBreaker, () -> {
                return transport.send(address, target, method, args);
            });

            try {
                return checkedSupplier.get();
            } catch (CallNotPermittedException e) {
                // switch to another node at once, without backoff or using up an attempt
                rejected.add(address);
                if (rejected.containsAll(publishedList)) {
                    throw e;
                }
            } catch (ConnectException | WriteFailureException | TimeoutException |
                     ClosedChannelException e) {
                if (attempt++ >= MAX_ATTEMPTS) {
                    throw e;
                }
                try {
                    TimeUnit.SECONDS.sleep(backoffSeconds);
                    backoffSeconds *= BACKOFF_MULTIPLIER;
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    throw interruptedException;
                }
            } catch (Exception e) {
                throw e;
            } finally {
                invoked.add(address);
            }
        }
    }
}
