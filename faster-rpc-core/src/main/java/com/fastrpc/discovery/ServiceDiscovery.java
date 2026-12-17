package com.fastrpc.discovery;

import java.net.InetSocketAddress;
import java.util.List;

public interface ServiceDiscovery {

    void subscribeService(String serviceName);

    List<InetSocketAddress> getAddresses(String serviceName);

    void shutdown();

}
