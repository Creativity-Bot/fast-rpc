package com.fastrpc.test;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.proxy.JDKDirectStub;
import com.fastrpc.transport.impl.NettyClientTransport;

public class HelloServiceProxyTest {
    public static void main(String[] args) throws Throwable {
        int port = 9527;
        JDKDirectStub jdkStub = new JDKDirectStub(HelloService.class, "localhost", port, new NettyClientTransport(), CircuitBreakerConfig.ofDefaults());
        HelloService helloService = (HelloService) jdkStub.createProxy();
        String result = helloService.hello("faster-rpc");
        System.out.println(result);
    }
}
