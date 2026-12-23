package com.fastrpc.client;

import com.fastrpc.circuitbreaker.CircuitBreaker;
import com.fastrpc.circuitbreaker.CircuitBreakerStateMachine;
import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.client.impl.NettyClient;
import com.fastrpc.discovery.AddressResolver;
import com.fastrpc.exception.ConnectException;
import com.fastrpc.loadbalancer.LoadBalancer;
import com.fastrpc.loadbalancer.PickResult;
import com.fastrpc.loadbalancer.Picker;
import com.fastrpc.protocol.Frame;
import com.fastrpc.transport.Transport;

import java.net.InetSocketAddress;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The client side of one target: resolves its addresses, keeps connections to them, and chooses one for each call.
 *
 * <p>The resolver, the load balancer and the connections change their state only in {@link #sync}. A call normally
 * does not enter it: it reads the volatile {@link #picker}. Only a call that finds nothing ready is queued there.
 */
public final class ClientChannel {
    static final int MAX_PENDING_CALLS = 1000;
    static final long MAX_WAIT_MILLIS = 3000;

    private final String name;
    private final AddressResolver resolver;
    private final Transport transport;
    private final CircuitBreakerConfig circuitBreakerConfig;
    private final SyncContext sync = new SyncContext();
    private final LoadBalancer loadBalancer;
    private final AtomicBoolean started = new AtomicBoolean();

    // written only in sync, read by any thread
    private volatile Picker picker = excluded -> PickResult.waitForNextPicker();

    // used only in sync
    private final Set<PendingPick> pending = new LinkedHashSet<>();
    private boolean closed;

    private static final class PendingPick {
        private final Set<InetSocketAddress> excluded;
        private final CompletableFuture<PickResult> result = new CompletableFuture<>();

        private PendingPick(Set<InetSocketAddress> excluded) {
            this.excluded = excluded;
        }
    }

    /**
     * @param name used in messages only
     */
    public ClientChannel(String name, AddressResolver resolver, LoadBalancer.Factory loadBalancerFactory,
                         Transport transport, CircuitBreakerConfig circuitBreakerConfig) {
        this.name = name;
        this.resolver = resolver;
        this.transport = transport;
        this.circuitBreakerConfig = circuitBreakerConfig != null ? circuitBreakerConfig : CircuitBreakerConfig.ofDefaults();
        this.loadBalancer = loadBalancerFactory.create(new BalancerHelper());
    }

    public Transport getTransport() {
        return transport;
    }

    /**
     * Starts resolving and connecting. The first call does this too, so calling it is optional.
     *
     * @throws RuntimeException if the resolver fails to start; the next call tries again
     */
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        try {
            // may block, so it runs on the calling thread and not in sync
            resolver.start(new ResolverListener());
        } catch (RuntimeException e) {
            started.set(false);
            sync.execute(() -> loadBalancer.onResolutionError(e));
            throw e;
        }
    }

    /**
     * Chooses a connection, waiting while the connections are being established. Must not be called on an event loop.
     * A picked connection must be passed to {@link #send} or released.
     *
     * @param excluded addresses this call has already tried
     * @return a picked connection, or null if every ready one is excluded
     * @throws ConnectException if no address can be reached
     * @throws com.fastrpc.exception.CallNotPermittedException if the circuit breakers of all ready connections are open
     */
    public PickResult pick(Set<InetSocketAddress> excluded) throws InterruptedException {
        try {
            start();
        } catch (RuntimeException e) {
            throw new ConnectException(e);
        }
        PickResult result = picker.pick(excluded);
        if (result.kind() == PickResult.Kind.WAIT) {
            result = waitForPick(new PendingPick(Set.copyOf(excluded)));
        }
        return switch (result.kind()) {
            case PICKED -> result;
            case EXHAUSTED -> null;
            case REJECTED -> throw (RuntimeException) result.cause();
            default -> {
                // the addresses may have changed; a later attempt sees the new ones
                resolver.refresh();
                // a new exception per call, so that the stack trace is the caller's own
                throw new ConnectException(result.cause());
            }
        };
    }

    /**
     * Sends the request over a picked connection, waits for the response, and tells the circuit breaker the outcome.
     */
    public Object send(PickResult picked, Frame request) throws Throwable {
        CircuitBreaker circuitBreaker = picked.connection().getCircuitBreaker();
        Object response;
        try {
            response = transport.send(picked.channel(), request);
        } catch (Throwable t) {
            circuitBreaker.onError(t);
            throw t;
        }
        circuitBreaker.onSuccess();
        return response;
    }

    /**
     * Closes the connections. Calls that are waiting or arrive later fail with IllegalStateException.
     */
    public void close() {
        sync.execute(() -> {
            if (closed) {
                return;
            }
            closed = true;
            loadBalancer.close();
            replacePicker(excluded -> PickResult.rejected(new IllegalStateException("client " + name + " is closed")));
        });
    }

    private PickResult waitForPick(PendingPick waiter) throws InterruptedException {
        sync.execute(() -> enqueue(waiter));
        try {
            return waiter.result.get(MAX_WAIT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            if (abandon(waiter)) {
                return PickResult.unavailable(new IllegalStateException(
                        "no connection to " + name + " within " + MAX_WAIT_MILLIS + " ms"));
            }
            // completed at the last moment
            return waiter.result.join();
        } catch (InterruptedException e) {
            if (!abandon(waiter)) {
                waiter.result.join().release();
            }
            throw e;
        } catch (ExecutionException e) {
            // a picker threw
            return PickResult.unavailable(e.getCause());
        }
    }

    private boolean abandon(PendingPick waiter) {
        if (!waiter.result.cancel(false)) {
            return false;
        }
        sync.execute(() -> pending.remove(waiter));
        return true;
    }

    // ---- everything below runs in sync ----

    private void enqueue(PendingPick waiter) {
        // Pick again: the picker may have been replaced since the caller looked at it, and nobody would wake it up.
        if (complete(waiter)) {
            return;
        }
        if (pending.size() >= MAX_PENDING_CALLS) {
            waiter.result.complete(PickResult.unavailable(new IllegalStateException(
                    MAX_PENDING_CALLS + " calls are already waiting for a connection to " + name)));
            return;
        }
        pending.add(waiter);
    }

    private void replacePicker(Picker next) {
        picker = next;
        pending.removeIf(this::complete);
    }

    /**
     * Returns false if the waiter has to keep waiting.
     */
    private boolean complete(PendingPick waiter) {
        if (waiter.result.isDone()) {
            return true;
        }
        PickResult result;
        try {
            result = picker.pick(waiter.excluded);
        } catch (RuntimeException e) {
            waiter.result.completeExceptionally(e);
            return true;
        }
        if (result.kind() == PickResult.Kind.WAIT) {
            return false;
        }
        if (!waiter.result.complete(result)) {
            // the caller gave up while we were picking
            result.release();
        }
        return true;
    }

    private final class ResolverListener implements AddressResolver.Listener {
        @Override
        public void onAddresses(List<InetSocketAddress> addresses) {
            List<InetSocketAddress> copy = List.copyOf(addresses);
            sync.execute(() -> {
                if (!closed) {
                    loadBalancer.onAddresses(copy);
                }
            });
        }

        @Override
        public void onError(Throwable cause) {
            sync.execute(() -> {
                if (!closed) {
                    loadBalancer.onResolutionError(cause);
                }
            });
        }
    }

    private final class BalancerHelper implements LoadBalancer.Helper {
        @Override
        public SubConnection createConnection(InetSocketAddress address, Runnable onStateChange) {
            CircuitBreaker circuitBreaker = new CircuitBreakerStateMachine(
                    address.getHostString() + ":" + address.getPort(), circuitBreakerConfig);
            return new SubConnection(address, circuitBreaker, () -> transport.connect(address),
                    NettyClient.timer(), sync, onStateChange);
        }

        @Override
        public void updatePicker(Picker next) {
            if (!closed) {
                replacePicker(next);
            }
        }
    }
}
