package com.fastrpc.discovery.impl;

import com.fastrpc.discovery.AddressResolver;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Resolves a fixed {@code host:port}. The DNS lookup blocks, so it runs on its own thread.
 */
public final class DirectAddressResolver implements AddressResolver {
    private static final ExecutorService EXECUTOR =
            Executors.newCachedThreadPool(new DefaultThreadFactory("frpc-client-resolver", true));

    private final String host;
    private final int port;
    private final AtomicBoolean resolving = new AtomicBoolean();
    private volatile Listener listener;

    public DirectAddressResolver(String host, int port) {
        this.host = host;
        this.port = port;
    }

    @Override
    public void start(Listener listener) {
        this.listener = listener;
        refresh();
    }

    @Override
    public void refresh() {
        // one lookup at a time; the JDK caches the result, so frequent refreshes are cheap
        if (listener != null && resolving.compareAndSet(false, true)) {
            EXECUTOR.execute(this::resolve);
        }
    }

    private void resolve() {
        try {
            InetSocketAddress address = new InetSocketAddress(host, port);
            if (address.isUnresolved()) {
                listener.onError(new UnknownHostException(host));
            } else {
                listener.onAddresses(List.of(address));
            }
        } finally {
            resolving.set(false);
        }
    }
}
