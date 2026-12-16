package com.fastrpc.discovery;

import java.net.InetSocketAddress;
import java.util.List;

public interface ServiceDiscovery {

    void subscribeService(String targetInterfaceName);

    List<InetSocketAddress> getAddresses(String serviceName);

    void shutdown();

}
