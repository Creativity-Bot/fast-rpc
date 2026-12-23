package com.fastrpc.loadbalancer;

import java.net.InetSocketAddress;
import java.util.Set;

/**
 * Chooses a connection for one attempt of a call. Called by many threads at once, so it must be fast and thread-safe.
 */
@FunctionalInterface
public interface Picker {

    /**
     * @param excluded addresses this call has already tried
     */
    PickResult pick(Set<InetSocketAddress> excluded);
}
