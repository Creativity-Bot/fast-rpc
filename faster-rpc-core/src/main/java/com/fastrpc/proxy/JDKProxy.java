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
import com.fastrpc.transport.impl.NettyClientTransport;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class JDKProxy implements InvocationHandler {
    private static final int MAX_ATTEMPTS = 3;
    private static final int BACKOFF_PERIOD = 1;
    private static final int BACKOFF_MULTIPLIER = 2;

    private Class<?> target;
    private String ip;
    private int port;
    private ServiceDiscovery discovery;
    private LoadBalancer loadBalancer;
    private Transport transport;
    private CircuitBreakerConfig circuitBreakerConfig;
    private ConcurrentHashMap<String, CircuitBreakerStateMachine> circuitBreakerMap;



    public JDKProxy(Class<?> target, String ip, int port) {
        this(target, ip, port, new NettyClientTransport(), null);
    }

    public JDKProxy(Class<?> target, String ip, int port, Transport transport, CircuitBreakerConfig circuitBreakerConfig) {
        this(target, ip, port, null, null, transport, circuitBreakerConfig);
    }

    public JDKProxy(Class<?> target, LoadBalancer loadBalancer, ServiceDiscovery discovery, Transport transport, CircuitBreakerConfig circuitBreakerConfig) {
        this(target, null, -1, loadBalancer, discovery, transport, circuitBreakerConfig);
    }

    public JDKProxy(Class<?> target, String ip, int port, LoadBalancer loadBalancer, ServiceDiscovery discovery, Transport transport, CircuitBreakerConfig circuitBreakerConfig) {
        this.target = target;
        this.ip = ip;
        this.port = port;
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
        long backoffSeconds = BACKOFF_PERIOD;

        // keep record of used nodes
        List<InetSocketAddress> invoked = new ArrayList<>(MAX_ATTEMPTS);

        for (int attempt = 1; ;) {

            // 1. get the latest endpoints from service discovery
            List<InetSocketAddress> publishedList = discovery.getAddresses(target.getName());

            // 2. filter out those have been tried
            List<InetSocketAddress> filteredList = publishedList.stream().filter(address -> !invoked.contains(address)).toList();

            // 3. select address from load balancer
            InetSocketAddress address = loadBalancer.select(target.getName(), filteredList);

            // 4. search circuit breaker by ip and port
            CircuitBreakerStateMachine circuitBreaker = circuitBreakerMap.computeIfAbsent(address.getHostString() + ":" + address.getPort(), (k) -> new CircuitBreakerStateMachine(k, circuitBreakerConfig));

            // 5. decorate transport layer with circuit breaker layer
            CheckedSupplier checkedSupplier = CircuitBreaker.decorateCheckedRunnable(circuitBreaker, () -> {
                return transport.send(address, target, method, args);
            });

            try {
                return checkedSupplier.get();
            } catch (ConnectException | WriteFailureException | TimeoutException e) {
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
            } catch (CallNotPermittedException e){
                // no ops
            } catch (Exception e) {
                throw e;
            } finally {
                invoked.add(address);
            }
        }
    }
}
