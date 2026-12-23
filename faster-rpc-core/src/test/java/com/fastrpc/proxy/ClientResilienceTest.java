package com.fastrpc.proxy;

import com.fastrpc.circuitbreaker.CircuitBreakerStateMachine;
import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.circuitbreaker.constant.StateTransition;
import com.fastrpc.client.ClientChannel;
import com.fastrpc.client.FakeTransport;
import com.fastrpc.config.ServiceMap;
import com.fastrpc.config.ServiceRateLimiter;
import com.fastrpc.discovery.AddressResolver;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.discovery.impl.DirectAddressResolver;
import com.fastrpc.discovery.impl.DiscoveryAddressResolver;
import com.fastrpc.exception.CallNotPermittedException;
import com.fastrpc.exception.ConnectException;
import com.fastrpc.exception.SerializationException;
import com.fastrpc.exception.TimeoutException;
import com.fastrpc.loadbalancer.impl.RoundRobinLoadBalancer;
import com.fastrpc.protocol.Frame;
import com.fastrpc.server.impl.NettyServer;
import com.fastrpc.transport.Transport;
import com.fastrpc.transport.impl.NettyClientTransport;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClientResilienceTest {

    public interface EchoService {
        String echo(Object value);
    }

    private static final class NotSerializable {
    }

    @Test
    void concurrentFirstCallsShareOneConnection() throws Exception {
        int callers = 20;
        AtomicInteger attempts = new AtomicInteger();
        Transport counting = new NettyClientTransport() {
            @Override
            public ChannelFuture connect(InetSocketAddress address) {
                attempts.incrementAndGet();
                return super.connect(address);
            }
        };
        ExecutorService executor = Executors.newFixedThreadPool(callers);
        try (TestServer server = new TestServer()) {
            EchoService service = stub(new DirectAddressResolver("127.0.0.1", server.port), counting, CircuitBreakerConfig.ofDefaults());
            List<Future<String>> calls = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                String value = "v" + i;
                calls.add(executor.submit(() -> service.echo(value)));
            }
            for (int i = 0; i < callers; i++) {
                assertEquals("v" + i, calls.get(i).get());
            }
            assertEquals(1, attempts.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(value = 40, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void callsSurviveNodesJoiningAndLeaving() throws Exception {
        PushDiscovery discovery = new PushDiscovery();
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try (TestServer first = new TestServer(); TestServer second = new TestServer(); TestServer third = new TestServer()) {
            discovery.publish(first, second);
            EchoService service = stub(new DiscoveryAddressResolver(discovery, "echo"));
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            List<Future<Integer>> results = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                results.add(executor.submit(() -> {
                    int calls = 0;
                    while (System.nanoTime() < end) {
                        String value = Thread.currentThread().getName() + calls;
                        long begin = System.nanoTime();
                        assertEquals(value, service.echo(value));
                        assertBelowBackoff(begin);
                        calls++;
                    }
                    return calls;
                }));
            }
            while (System.nanoTime() < end) {
                discovery.publish(second, third);
                Thread.sleep(20);
                discovery.publish(third, first);
                Thread.sleep(20);
                discovery.publish(first, second);
                Thread.sleep(20);
            }
            for (Future<Integer> result : results) {
                assertTrue(result.get() > 0);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void clientReconnectsAfterTheServerRestarts() throws Exception {
        int port = closedPort();
        EchoService service = direct("127.0.0.1", port);
        try (TestServer ignored = new TestServer(port)) {
            assertEquals("before", service.echo("before"));
        }
        assertThrows(ConnectException.class, () -> service.echo("down"));
        try (TestServer ignored = new TestServer(port)) {
            assertEquals("after", service.echo("after"));
        }
    }

    @Test
    void unresolvableHostFailsWithConnectException() {
        // ".invalid" is reserved (RFC 2606) and never resolves
        EchoService service = direct("nowhere.invalid", 9);
        assertThrows(ConnectException.class, () -> service.echo("a"));
    }

    @Test
    void unserializableArgumentFailsWithoutRetry() throws Exception {
        EchoService service = direct("127.0.0.1", closedPort());
        long begin = System.nanoTime();
        assertThrows(SerializationException.class, () -> service.echo(new NotSerializable()));
        assertBelowBackoff(begin);
    }

    @Test
    void serializationFailureIsIgnoredByTheCircuitBreaker() {
        CircuitBreakerStateMachine breaker = new CircuitBreakerStateMachine("test", CircuitBreakerConfig.custom()
                .initialState(StateTransition.State.HALF_OPEN)
                .permittedNumberOfCallsInHalfOpenState(1)
                .build());

        breaker.acquirePermission();
        breaker.onError(new SerializationException("bad argument", null));

        assertEquals(StateTransition.State.HALF_OPEN, breaker.getState());
        // the permission was given back, so the probe call is still available
        breaker.acquirePermission();
    }

    @Test
    void failedCallSwitchesNodeWithoutBackoff() throws Exception {
        InetSocketAddress bad = new InetSocketAddress("127.0.0.1", 1);
        InetSocketAddress good = new InetSocketAddress("127.0.0.1", 2);
        List<Channel> badChannels = new CopyOnWriteArrayList<>();
        Transport transport = new FakeTransport() {
            @Override
            public ChannelFuture connect(InetSocketAddress address) {
                ChannelFuture attempt = super.connect(address);
                if (address.equals(bad)) {
                    badChannels.add(attempt.channel());
                }
                ((io.netty.channel.ChannelPromise) attempt).setSuccess();
                return attempt;
            }

            @Override
            public Object send(Channel channel, Frame request) {
                if (badChannels.contains(channel)) {
                    throw new TimeoutException("rpc timeout");
                }
                return "good";
            }
        };
        PushDiscovery discovery = new PushDiscovery();
        discovery.publish(List.of(bad, good));
        EchoService service = stub(new DiscoveryAddressResolver(discovery, "echo"), transport, CircuitBreakerConfig.ofDefaults());
        for (int i = 0; i < 4; i++) {
            long begin = System.nanoTime();
            assertEquals("good", service.echo("a"));
            assertBelowBackoff(begin);
        }
    }

    @Test
    void timeoutsOpenTheCircuitBreaker() {
        Transport silent = new FakeTransport() {
            @Override
            public ChannelFuture connect(InetSocketAddress address) {
                ChannelFuture attempt = super.connect(address);
                ((io.netty.channel.ChannelPromise) attempt).setSuccess();
                return attempt;
            }

            @Override
            public Object send(Channel channel, Frame request) {
                throw new TimeoutException("rpc timeout");
            }
        };
        EchoService service = stub(new DirectAddressResolver("127.0.0.1", 1), silent,
                CircuitBreakerConfig.custom().minimumNumberOfCalls(3).build());
        assertThrows(TimeoutException.class, () -> service.echo("a"));
        assertThrows(CallNotPermittedException.class, () -> service.echo("a"));
    }

    private static void assertBelowBackoff(long begin) {
        long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
        assertTrue(millis < 900, "took " + millis + " ms, so it probably slept for a backoff period");
    }

    private static int closedPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static EchoService direct(String host, int port) {
        return stub(new DirectAddressResolver(host, port));
    }

    private static EchoService stub(AddressResolver resolver) {
        return stub(resolver, new NettyClientTransport(), CircuitBreakerConfig.ofDefaults());
    }

    private static EchoService stub(AddressResolver resolver, Transport transport, CircuitBreakerConfig config) {
        return (EchoService) new RpcStub(EchoService.class,
                new ClientChannel("test", resolver, RoundRobinLoadBalancer::new, transport, config)).createProxy();
    }

    private static final class PushDiscovery implements ServiceDiscovery {
        private volatile List<InetSocketAddress> addresses = List.of();
        private volatile Consumer<List<InetSocketAddress>> listener = ignored -> { };

        void publish(TestServer... servers) {
            List<InetSocketAddress> list = new ArrayList<>();
            for (TestServer server : servers) {
                list.add(new InetSocketAddress("127.0.0.1", server.port));
            }
            publish(list);
        }

        void publish(List<InetSocketAddress> list) {
            addresses = list;
            listener.accept(list);
        }

        @Override
        public void subscribeService(String serviceName, Consumer<List<InetSocketAddress>> listener) {
            this.listener = listener;
            listener.accept(addresses);
        }

        @Override
        public void shutdown() {
        }
    }

    private static final class TestServer implements AutoCloseable {
        private final int port;
        private final NettyServer server;

        private TestServer() throws Exception {
            this(closedPort());
        }

        private TestServer(int port) throws Exception {
            this.port = port;
            ServiceMap serviceMap = new ServiceMap();
            serviceMap.register(EchoService.class.getName(), (EchoService) String::valueOf);
            ServiceRateLimiter rateLimiter = new ServiceRateLimiter();
            rateLimiter.register(EchoService.class.getName(), 1e9, 1e9);
            this.server = new NettyServer("test", 1, 2, 2, serviceMap, rateLimiter, null,
                    "127.0.0.1", port, 60, 60, TimeUnit.SECONDS);
            this.server.start();
        }

        @Override
        public void close() {
            server.stop();
        }
    }
}
