package com.fastrpc.loadbalancer;

import com.fastrpc.client.SubConnection;

import java.net.InetSocketAddress;
import java.util.List;

/**
 * Decides which addresses to connect to, and publishes a {@link Picker} whenever the usable connections change.
 * There is one instance per client channel. All methods run in the channel's SyncContext, so they must not block
 * and need no locks.
 */
public interface LoadBalancer {

    /**
     * Receives the full address list.
     */
    void onAddresses(List<InetSocketAddress> addresses);

    /**
     * The addresses could not be resolved.
     */
    void onResolutionError(Throwable cause);

    void close();

    /**
     * What a load balancer may do to its channel.
     */
    interface Helper {
        /**
         * Creates an idle connection.
         *
         * @param onStateChange runs in the SyncContext after each state change
         */
        SubConnection createConnection(InetSocketAddress address, Runnable onStateChange);

        void updatePicker(Picker picker);
    }

    @FunctionalInterface
    interface Factory {
        LoadBalancer create(Helper helper);
    }
}
