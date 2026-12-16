package com.fastrpc.loadbalancer.impl;

import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RoundRobinLoadBalancerTest {

    private final RoundRobinLoadBalancer loadBalancer = new RoundRobinLoadBalancer();

    @Test
    void cyclesThroughAddressesInOrder() {
        List<InetSocketAddress> addresses = List.of(address(8081), address(8082), address(8083));

        assertEquals(address(8081), loadBalancer.select("com.example.Hello", addresses));
        assertEquals(address(8082), loadBalancer.select("com.example.Hello", addresses));
        assertEquals(address(8083), loadBalancer.select("com.example.Hello", addresses));
        assertEquals(address(8081), loadBalancer.select("com.example.Hello", addresses));
    }

    @Test
    void keepsAnIndependentCursorPerService() {
        List<InetSocketAddress> hello = List.of(address(8081), address(8082));
        List<InetSocketAddress> order = List.of(address(9091), address(9092));

        assertEquals(address(8081), loadBalancer.select("com.example.Hello", hello));
        assertEquals(address(9091), loadBalancer.select("com.example.Order", order));
        assertEquals(address(8082), loadBalancer.select("com.example.Hello", hello));
        assertEquals(address(9092), loadBalancer.select("com.example.Order", order));
    }

    @Test
    void usesTheCandidateListFromTheCurrentCall() {
        List<InetSocketAddress> all = List.of(address(8081), address(8082), address(8083));
        assertEquals(address(8081), loadBalancer.select("com.example.Hello", all));

        List<InetSocketAddress> remaining = List.of(address(8082), address(8083));
        assertEquals(address(8083), loadBalancer.select("com.example.Hello", remaining));
    }

    @Test
    void alwaysReturnsTheOnlyAddress() {
        List<InetSocketAddress> addresses = List.of(address(8081));

        assertEquals(address(8081), loadBalancer.select("com.example.Hello", addresses));
        assertEquals(address(8081), loadBalancer.select("com.example.Hello", addresses));
    }

    @Test
    void rejectsAnEmptyCandidateList() {
        IllegalStateException empty = assertThrows(IllegalStateException.class,
                () -> loadBalancer.select("com.example.Hello", List.of()));
        IllegalStateException missing = assertThrows(IllegalStateException.class,
                () -> loadBalancer.select("com.example.Hello", null));

        assertEquals("all services are temporarily unavailable", empty.getMessage());
        assertEquals("all services are temporarily unavailable", missing.getMessage());
    }

    @Test
    void staysPositiveAfterTheCursorOverflows() throws Exception {
        var cursors = RoundRobinLoadBalancer.class.getDeclaredField("services");
        cursors.setAccessible(true);
        @SuppressWarnings("unchecked")
        var services = (ConcurrentHashMap<String, AtomicInteger>) cursors.get(loadBalancer);
        services.put("com.example.Hello", new AtomicInteger(Integer.MAX_VALUE));

        List<InetSocketAddress> addresses = List.of(address(8081), address(8082));
        InetSocketAddress selected = loadBalancer.select("com.example.Hello", addresses);

        assertTrue(addresses.contains(selected));
    }

    @Test
    void distributesConcurrentCallsAcrossTheList() throws InterruptedException {
        List<InetSocketAddress> addresses = List.of(address(8081), address(8082), address(8083));
        int calls = 3_000;
        ConcurrentHashMap<InetSocketAddress, AtomicInteger> counts = new ConcurrentHashMap<>();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(calls);

        for (int i = 0; i < calls; i++) {
            pool.submit(() -> {
                try {
                    start.await();
                    InetSocketAddress selected = loadBalancer.select("com.example.Hello", addresses);
                    counts.computeIfAbsent(selected, key -> new AtomicInteger()).incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        start.countDown();
        done.await();
        pool.shutdown();

        assertEquals(calls, counts.values().stream().mapToInt(AtomicInteger::get).sum());
        assertEquals(3, counts.size());
        counts.values().forEach(count -> assertEquals(1_000, count.get()));
    }

    private static InetSocketAddress address(int port) {
        return InetSocketAddress.createUnresolved("127.0.0.1", port);
    }
}
