package com.fastrpc.registry.impl;

import com.fastrpc.registry.Registry;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;

import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ZKRegistry implements Registry {

    private final CuratorFramework client;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    public ZKRegistry(String zkServerAddress) {
        this.client = CuratorFrameworkFactory.newClient(zkServerAddress, 1000*60, 1000*15, new ExponentialBackoffRetry(1000, 3, 3000));
        this.client.start();
    }

    @Override
    public void registerService(String targetInterfaceName, InetSocketAddress hostAndPort) {
        String servicePath = servicePath(targetInterfaceName);
        try {
            if (client.checkExists().forPath(servicePath) == null) {
                this.client.create().creatingParentsIfNeeded().withMode(CreateMode.PERSISTENT).forPath(servicePath);
            }
            String nodeUrl = this.client.create().withMode(CreateMode.EPHEMERAL).forPath(servicePath + "/" + hostAndPort.getAddress().getHostAddress() + ":" + hostAndPort.getPort());

            log.debug("node is created {} ", nodeUrl);
        } catch (Exception e) {
            log.error("node created error ", e);
            throw new RuntimeException("register service to zookeeper failed");
        }
    }

    @Override
    public void shutdown() {
        if (closed.compareAndSet(false, true)) {
            this.client.close();
        }
    }

    private String servicePath(String targetInterfaceName) {
        return SERVICE_PREFIX + "/" + targetInterfaceName + SERVICE_SUFFIX;
    }
}
