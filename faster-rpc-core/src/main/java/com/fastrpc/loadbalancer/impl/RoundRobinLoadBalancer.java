package com.fastrpc.loadbalancer.impl;

import com.fastrpc.loadbalancer.LoadBalancer;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class RoundRobinLoadBalancer implements LoadBalancer {

    private final Map<String, AtomicInteger> services = new ConcurrentHashMap<>();

    @Override
    public InetSocketAddress select(String serviceName, List<InetSocketAddress> addresses) {
        if (addresses == null || addresses.isEmpty()) {
            throw new IllegalStateException("all services are temporarily unavailable");
        }
        services.putIfAbsent(serviceName, new AtomicInteger());
        int index = services.get(serviceName).getAndIncrement() & Integer.MAX_VALUE;
        return addresses.get(index % addresses.size());
    }
}
