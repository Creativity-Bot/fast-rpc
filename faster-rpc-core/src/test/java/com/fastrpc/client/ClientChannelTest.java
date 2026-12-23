package com.fastrpc.client;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.circuitbreaker.constant.StateTransition;
import com.fastrpc.discovery.AddressResolver;
import com.fastrpc.exception.CallNotPermittedException;
import com.fastrpc.exception.ConnectException;
import com.fastrpc.loadbalancer.PickResult;
import com.fastrpc.loadbalancer.impl.RoundRobinLoadBalancer;
import io.netty.channel.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ClientChannelTest {
    private static final InetSocketAddress A = new InetSocketAddress("127.0.0.1", 1);
    private static final InetSocketAddress B = new InetSocketAddress("127.0.0.1", 2);
    private static final InetSocketAddress C = new InetSocketAddress("127.0.0.1", 3);

    private final ExecutorService callers = Executors.newCachedThreadPool();
    private final FakeTransport transport = new FakeTransport();
    private final FakeResolver resolver = new FakeResolver();
    private ClientChannel channel = channel(CircuitBreakerConfig.ofDefaults());

    private static final class FakeResolver implements AddressResolver {
        private final AtomicInteger refreshes = new AtomicInteger();
        private volatile Listener listener;

        @Override
        public void start(Listener listener) {
            this.listener = listener;
        }

        @Override
        public void refresh() {
            refreshes.incrementAndGet();
        }
    }

    private ClientChannel channel(CircuitBreakerConfig config) {
        return new ClientChannel("test", resolver, RoundRobinLoadBalancer::new, transport, config);
    }

    @AfterEach
    void tearDown() {
        channel.close();
        callers.shutdownNow();
    }

    @Test
    void callsWaitForTheFirstConnectionAndShareIt() throws Exception {
        List<Future<PickResult>> calls = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            calls.add(callers.submit(() -> channel.pick(Set.of())));
        }
        publish(A);
        Channel connected = accept(A);
        for (Future<PickResult> call : calls) {
            assertSame(connected, call.get().channel());
        }
        assertTrue(transport.attemptsTo(A).isEmpty());
    }

    @Test
    void callsAreSpreadEvenly() throws Exception {
        connect(A, B, C);
        assertEquals(Map.of(A, 10, B, 10, C, 10), pickMany(30));
    }

    @Test
    void unreachableNodeIsNotPickedAndComesBackByItself() throws Exception {
        publish(A, B);
        accept(A);
        transport.nextAttempt(B).setFailure(new IOException("refused"));
        awaitTargets(A);
        // no call asked for B, the load balancer keeps trying it
        accept(B);
        awaitTargets(A, B);
    }

    @Test
    void addedNodeReceivesCallsOnlyWhenConnectedAndRemovedNodeDrains() throws Exception {
        connect(A);
        Channel connectionToA = channel.pick(Set.of()).channel();

        publish(A, B);
        assertEquals(Set.of(A), pickMany(4).keySet());
        accept(B);
        awaitTargets(A, B);

        publish(B);
        awaitTargets(B);
        // a call may still be waiting for its response on A
        assertTrue(connectionToA.isOpen());
    }

    @Test
    void emptyAddressListKeepsTheOldNodes() throws Exception {
        connect(A);
        publish();
        assertEquals(Set.of(A), pickMany(4).keySet());
    }

    @Test
    void failsFastWhenNoAddressIsPublishedAndRecovers() throws Exception {
        channel.start();
        publish();
        assertThrows(ConnectException.class, () -> channel.pick(Set.of()));
        connect(A);
    }

    @Test
    void resolutionErrorFailsTheCallAndAsksForARefresh() {
        channel.start();
        resolver.listener.onError(new UnknownHostException("nowhere"));
        ConnectException failure = assertThrows(ConnectException.class, () -> channel.pick(Set.of()));
        assertInstanceOf(UnknownHostException.class, failure.getCause());
        assertEquals(1, resolver.refreshes.get());
    }

    @Test
    void waitingCallsFailWhenEveryNodeFailed() throws Exception {
        Future<PickResult> call = callers.submit(() -> channel.pick(Set.of()));
        publish(A);
        transport.nextAttempt(A).setFailure(new IOException("refused"));
        ExecutionException failure = assertThrows(ExecutionException.class, call::get);
        assertInstanceOf(ConnectException.class, failure.getCause());
        assertEquals("refused", failure.getCause().getCause().getMessage());
    }

    @Test
    void waitIsBoundedInTime() {
        long begin = System.nanoTime();
        assertThrows(ConnectException.class, () -> channel.pick(Set.of()));
        long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
        assertTrue(millis >= ClientChannel.MAX_WAIT_MILLIS - 50 && millis < ClientChannel.MAX_WAIT_MILLIS + 2000, millis + " ms");
    }

    @Test
    void numberOfWaitingCallsIsBounded() throws Exception {
        List<Future<PickResult>> calls = new ArrayList<>();
        for (int i = 0; i < ClientChannel.MAX_PENDING_CALLS + 1; i++) {
            calls.add(callers.submit(() -> channel.pick(Set.of())));
        }
        // one is turned away while the others still wait
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (calls.stream().noneMatch(Future::isDone) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(1, calls.stream().filter(Future::isDone).count());
    }

    @Test
    void triedNodesAreExcluded() throws Exception {
        connect(A, B);
        for (int i = 0; i < 4; i++) {
            assertEquals(B, channel.pick(Set.of(A)).connection().getAddress());
        }
        assertNull(channel.pick(Set.of(A, B)));
    }

    @Test
    void nodeWithAnOpenCircuitBreakerIsSkipped() throws Exception {
        channel = channel(CircuitBreakerConfig.custom().minimumNumberOfCalls(1).build());
        connect(A, B);
        PickResult toA = channel.pick(Set.of(B));
        toA.connection().getCircuitBreaker().onError(new ConnectException("test"));
        assertEquals(Set.of(B), pickMany(4).keySet());

        channel.pick(Set.of()).connection().getCircuitBreaker().onError(new ConnectException("test"));
        assertThrows(CallNotPermittedException.class, () -> channel.pick(Set.of()));
    }

    @Test
    void connectFailuresDoNotCountInTheCircuitBreaker() throws Exception {
        channel = channel(CircuitBreakerConfig.custom().minimumNumberOfCalls(1).build());
        Future<PickResult> call = callers.submit(() -> channel.pick(Set.of()));
        publish(A);
        transport.nextAttempt(A).setFailure(new IOException("refused"));
        assertThrows(ExecutionException.class, call::get);
        accept(A);
        awaitTargets(A);
    }

    @Test
    void releasedPermissionCanBeUsedAgain() throws Exception {
        channel = channel(CircuitBreakerConfig.custom()
                .initialState(StateTransition.State.HALF_OPEN).permittedNumberOfCallsInHalfOpenState(1).build());
        PickResult only = connectOne(A);
        assertThrows(CallNotPermittedException.class, () -> channel.pick(Set.of()));
        only.release();
        assertEquals(A, channel.pick(Set.of()).connection().getAddress());
    }

    @Test
    void closeFailsWaitingAndLaterCallsAndClosesConnections() throws Exception {
        Channel connected = connectOne(A).channel();
        channel.close();
        assertFalse(connected.isOpen());
        assertThrows(IllegalStateException.class, () -> channel.pick(Set.of()));

        ClientChannel waiting = channel(CircuitBreakerConfig.ofDefaults());
        Future<PickResult> call = callers.submit(() -> waiting.pick(Set.of()));
        Thread.sleep(100);
        waiting.close();
        assertInstanceOf(IllegalStateException.class, assertThrows(ExecutionException.class, call::get).getCause());
    }

    private void publish(InetSocketAddress... addresses) {
        channel.start();
        // a caller may have started the channel, but not yet reached the resolver
        while (resolver.listener == null) {
            Thread.onSpinWait();
        }
        resolver.listener.onAddresses(List.of(addresses));
    }

    private Channel accept(InetSocketAddress address) throws InterruptedException {
        var attempt = transport.nextAttempt(address);
        attempt.setSuccess();
        return attempt.channel();
    }

    private void connect(InetSocketAddress... addresses) throws Exception {
        publish(addresses);
        for (InetSocketAddress address : addresses) {
            accept(address);
        }
        awaitTargets(addresses);
    }

    /** Connects and returns the first pick, for tests that must not use up permissions. */
    private PickResult connectOne(InetSocketAddress address) throws Exception {
        publish(address);
        accept(address);
        return channel.pick(Set.of());
    }

    private Map<InetSocketAddress, Integer> pickMany(int calls) throws InterruptedException {
        Map<InetSocketAddress, Integer> counts = new HashMap<>();
        for (int i = 0; i < calls; i++) {
            counts.merge(channel.pick(Set.of()).connection().getAddress(), 1, Integer::sum);
        }
        return counts;
    }

    /** Waits until the calls go to exactly these addresses. */
    private void awaitTargets(InetSocketAddress... expected) throws InterruptedException {
        Set<InetSocketAddress> targets = new HashSet<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            try {
                targets = pickMany(6).keySet();
            } catch (ConnectException e) {
                targets = Set.of();
            }
            if (targets.equals(Set.of(expected))) {
                return;
            }
            Thread.sleep(5);
        }
        assertEquals(Set.of(expected), targets);
    }
}
