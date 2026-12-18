package com.fastrpc.discovery.impl;


import com.fastrpc.discovery.ServiceDiscovery;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheEvent;
import org.apache.curator.retry.ExponentialBackoffRetry;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@Slf4j
public class ZkDiscovery implements ServiceDiscovery {

    final static String SERVICE_PREFIX = "/frpc";
    final static String SERVICE_SUFFIX = "/address";

    private final CuratorFramework client;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final Map<String, List<InetSocketAddress>> map;

    public ZkDiscovery(String zkServerAddress) {
        this.client = CuratorFrameworkFactory.newClient(zkServerAddress, 1000*60, 1000*15, new ExponentialBackoffRetry(1000, 3, 3000));
        this.map = new ConcurrentHashMap<>();
        this.client.start();
    }

    @Override
    public void subscribeService(String serviceName) {
        String serviceFullPath = servicePath(serviceName);

        try {
            List<String> newNodes = client.getChildren().forPath(serviceFullPath);
            map.put(serviceName, List.copyOf(mapPathToSocketAddr(newNodes)));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        // add listener on service for update in the future
        CuratorCache curatorCache = CuratorCache.build(client, serviceFullPath);
        CuratorCacheListener curatorCacheListener = CuratorCacheListener.builder()
                .forPathChildrenCache(serviceFullPath, client, (client, event) -> {
                    PathChildrenCacheEvent.Type type = event.getType();
                    if (type == PathChildrenCacheEvent.Type.CHILD_ADDED
                            || type == PathChildrenCacheEvent.Type.CHILD_REMOVED
                            || type == PathChildrenCacheEvent.Type.CHILD_UPDATED
                            || type == PathChildrenCacheEvent.Type.INITIALIZED) {
                        try {
                            List<String> newNodes = client.getChildren().forPath(serviceFullPath);
                            map.put(serviceName, List.copyOf(mapPathToSocketAddr(newNodes)));
                        } catch (RuntimeException e) {
                            log.error("service watch update failed", e);
                        }
                    }
                }).build();
        curatorCache.listenable().addListener(curatorCacheListener);
        curatorCache.start();
    }

    @Override
    public List<InetSocketAddress> getAddresses(String serviceName) {
        return map.get(serviceName);
    }


    @Override
    public void shutdown() {
        if (closed.compareAndSet(false, true)) {
            this.client.close();
        }
    }

    private List<InetSocketAddress> mapPathToSocketAddr(List<String> serviceAddresses) {
        return serviceAddresses.stream()
                .map(s -> s.split(":"))
                .map(s -> new InetSocketAddress(s[0], Integer.parseInt(s[1])))
                .collect(Collectors.toList());
    }

    private String servicePath(String serviceName) {
        return SERVICE_PREFIX + "/" + serviceName + SERVICE_SUFFIX;
    }
}
