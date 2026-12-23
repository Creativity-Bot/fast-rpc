package com.fastrpc.test;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.client.ClientChannel;
import com.fastrpc.discovery.impl.DirectAddressResolver;
import com.fastrpc.loadbalancer.impl.RoundRobinLoadBalancer;
import com.fastrpc.proxy.RpcStub;
import com.fastrpc.transport.impl.NettyClientTransport;

public class HelloServiceProxyTest {
    public static void main(String[] args) throws Throwable {
        int port = 9527;
        ClientChannel channel = new ClientChannel("test", new DirectAddressResolver("localhost", port),
                RoundRobinLoadBalancer::new, new NettyClientTransport(), CircuitBreakerConfig.ofDefaults());
        RpcStub jdkStub = new RpcStub(HelloService.class, channel);
        HelloService helloService = (HelloService) jdkStub.createProxy();
        String result = helloService.hello("faster-rpc");
        System.out.println(result);
    }
}
