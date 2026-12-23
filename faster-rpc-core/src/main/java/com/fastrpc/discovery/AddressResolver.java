package com.fastrpc.discovery;

import java.net.InetSocketAddress;
import java.util.List;

/**
 * Supplies the addresses of one client target.
 */
public interface AddressResolver {

    /**
     * Starts resolving. Called once.
     */
    void start(Listener listener);

    /**
     * A hint that the known addresses may be stale. Must not block.
     */
    void refresh();

    interface Listener {
        /** Receives the full address list, not a delta. */
        void onAddresses(List<InetSocketAddress> addresses);

        void onError(Throwable cause);
    }
}
