package com.fastrpc.discovery;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.function.Consumer;

public interface ServiceDiscovery {

    /**
     * Delivers the full address list of the service now and again after every change. The listener does not block.
     */
    void subscribeService(String serviceName, Consumer<List<InetSocketAddress>> listener);

    void shutdown();

}
