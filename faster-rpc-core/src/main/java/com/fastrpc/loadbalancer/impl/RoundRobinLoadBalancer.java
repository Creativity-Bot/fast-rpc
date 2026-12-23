package com.fastrpc.loadbalancer.impl;

import com.fastrpc.circuitbreaker.CircuitBreaker;
import com.fastrpc.client.ConnectionState;
import com.fastrpc.client.SubConnection;
import com.fastrpc.exception.CallNotPermittedException;
import com.fastrpc.loadbalancer.LoadBalancer;
import com.fastrpc.loadbalancer.PickResult;
import com.fastrpc.loadbalancer.Picker;
import io.netty.channel.Channel;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Keeps a connection to every address and spreads the calls evenly over the ready ones.
 */
@Slf4j
public final class RoundRobinLoadBalancer implements LoadBalancer {
    private final Helper helper;

    // every address, whatever its state; the picker only gets the ready ones
    private Map<InetSocketAddress, SubConnection> connections = new LinkedHashMap<>();
    private List<SubConnection> publishedReady = List.of();
    private Throwable resolutionError;

    public RoundRobinLoadBalancer(Helper helper) {
        this.helper = helper;
    }

    @Override
    public void onAddresses(List<InetSocketAddress> addresses) {
        if (addresses.isEmpty()) {
            if (connections.isEmpty()) {
                onResolutionError(new IllegalStateException("no address is published"));
            } else {
                // more likely a registry problem than every provider leaving at once
                log.warn("ignored an empty address list, still using {}", connections.keySet());
            }
            return;
        }
        Map<InetSocketAddress, SubConnection> removed = connections;
        Map<InetSocketAddress, SubConnection> updated = new LinkedHashMap<>();
        for (InetSocketAddress address : addresses) {
            SubConnection existing = removed.remove(address);
            if (existing != null) {
                updated.put(address, existing);
            } else {
                updated.computeIfAbsent(address, key -> helper.createConnection(key, this::onStateChange));
            }
        }
        connections = updated;
        // publish the new picker first, so that no call is sent to a removed address
        onStateChange();
        removed.values().forEach(SubConnection::shutdown);
    }

    @Override
    public void onResolutionError(Throwable cause) {
        resolutionError = cause;
        if (connections.isEmpty()) {
            publish();
        }
    }

    @Override
    public void close() {
        connections.values().forEach(SubConnection::closeNow);
        connections = new LinkedHashMap<>();
    }

    private void onStateChange() {
        for (SubConnection connection : connections.values()) {
            if (connection.getState() == ConnectionState.IDLE) {
                connection.requestConnection();
            }
        }
        publish();
    }

    private void publish() {
        List<SubConnection> ready = new ArrayList<>();
        boolean connecting = false;
        Throwable failure = resolutionError;
        for (SubConnection connection : connections.values()) {
            switch (connection.getState()) {
                case READY -> ready.add(connection);
                case IDLE, CONNECTING -> connecting = true;
                default -> failure = connection.getLastFailure();
            }
        }
        if (!ready.isEmpty() && ready.equals(publishedReady)) {
            // keep the current picker and its position
            return;
        }
        publishedReady = List.copyOf(ready);
        if (!ready.isEmpty()) {
            helper.updatePicker(new ReadyPicker(publishedReady));
        } else if (connecting) {
            helper.updatePicker(excluded -> PickResult.waitForNextPicker());
        } else {
            PickResult unavailable = PickResult.unavailable(failure);
            helper.updatePicker(excluded -> unavailable);
        }
    }

    private static final class ReadyPicker implements Picker {
        private final List<SubConnection> ready;
        // A random start, because a fixed one would favour the first address each time the picker is replaced.
        private final AtomicInteger index = new AtomicInteger(ThreadLocalRandom.current().nextInt(1 << 16));

        private ReadyPicker(List<SubConnection> ready) {
            this.ready = ready;
        }

        @Override
        public PickResult pick(Set<InetSocketAddress> excluded) {
            int start = index.getAndIncrement() & Integer.MAX_VALUE;
            boolean anyExcluded = false;
            boolean anyClosed = false;
            CircuitBreaker open = null;
            for (int i = 0; i < ready.size(); i++) {
                SubConnection connection = ready.get((start % ready.size() + i) % ready.size());
                if (excluded.contains(connection.getAddress())) {
                    anyExcluded = true;
                    continue;
                }
                Channel channel = connection.getChannel();
                if (channel == null || !channel.isActive()) {
                    // closed, and the picker without it is on its way
                    anyClosed = true;
                    continue;
                }
                // last, because it takes a permission
                if (!connection.getCircuitBreaker().tryAcquirePermission()) {
                    open = connection.getCircuitBreaker();
                    continue;
                }
                return PickResult.picked(connection, channel);
            }
            if (anyClosed) {
                return PickResult.waitForNextPicker();
            }
            if (anyExcluded) {
                return PickResult.exhausted();
            }
            return PickResult.rejected(CallNotPermittedException.createCallNotPermittedException(open));
        }
    }
}
