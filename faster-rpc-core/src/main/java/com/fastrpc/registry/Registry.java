package com.fastrpc.registry;

import java.net.InetSocketAddress;

public interface Registry {

    String SERVICE_PREFIX = "/frpc";
    String SERVICE_SUFFIX = "/address";

    void registerService(String applicationName, InetSocketAddress hostAndPort);

    void shutdown();
}
