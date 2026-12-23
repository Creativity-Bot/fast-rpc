package com.fastrpc.discovery.impl;

import com.fastrpc.discovery.AddressResolver;
import com.fastrpc.discovery.ServiceDiscovery;

/**
 * Follows the addresses that the service discovery pushes for one service.
 */
public final class DiscoveryAddressResolver implements AddressResolver {
    private final ServiceDiscovery discovery;
    private final String serviceName;

    public DiscoveryAddressResolver(ServiceDiscovery discovery, String serviceName) {
        this.discovery = discovery;
        this.serviceName = serviceName;
    }

    @Override
    public void start(Listener listener) {
        discovery.subscribeService(serviceName, listener::onAddresses);
    }

    @Override
    public void refresh() {
        // changes are pushed
    }
}
