package com.fastrpc.proxy;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.client.ClientChannel;
import com.fastrpc.config.ServiceMap;
import com.fastrpc.config.ServiceRateLimiter;
import com.fastrpc.constant.ClientCall;
import com.fastrpc.discovery.AddressResolver;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.discovery.impl.DirectAddressResolver;
import com.fastrpc.discovery.impl.DiscoveryAddressResolver;
import com.fastrpc.loadbalancer.impl.RoundRobinLoadBalancer;
import com.fastrpc.serializer.FastRPCSerializer;
import com.fastrpc.service.handler.FrameHandler;
import com.fastrpc.service.handler.HeartBeatHandler;
import com.fastrpc.service.handler.PacketHandler;
import com.fastrpc.service.handler.ProtocolExceptionHandler;
import com.fastrpc.service.handler.RateLimiterHandler;
import com.fastrpc.test.HelloService;
import com.fastrpc.transport.impl.NettyClientTransport;
import com.fastrpc.validation.ProtocolValidator;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.DefaultEventLoopGroup;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.timeout.IdleStateHandler;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CoreRpcEndToEndTest {

    private static final String SERVICE_NAME = "order-service";

    @Test
    void directStubCompletesTheRpc() throws Exception {
        try (EmbeddedServer server = new EmbeddedServer(name -> "direct:" + name)) {
            HelloService helloService = (HelloService) stub(new DirectAddressResolver("127.0.0.1", server.port)).createProxy();

            assertEquals("direct:faster-rpc", helloService.hello("faster-rpc"));
        }
    }

    @Test
    void discoveryStubRoundRobinsAcrossServers() throws Exception {
        try (EmbeddedServer first = new EmbeddedServer(name -> "first:" + name);
             EmbeddedServer second = new EmbeddedServer(name -> "second:" + name)) {
            HelloService helloService = discoveryStub(List.of(first.address(), second.address()));

            // the first calls go to whichever server connects first
            awaitBoth(helloService);
            // from here on the calls alternate
            String one = helloService.hello("rpc");
            String other = helloService.hello("rpc");
            assertEquals(Set.of("first:rpc", "second:rpc"), Set.of(one, other));
            assertEquals(one, helloService.hello("rpc"));
            assertEquals(other, helloService.hello("rpc"));
        }
    }

    @Test
    void discoveryStubSkipsADeadAddress() throws Exception {
        try (EmbeddedServer live = new EmbeddedServer(name -> "live:" + name)) {
            HelloService helloService = discoveryStub(
                    List.of(new InetSocketAddress("127.0.0.1", closedPort()), live.address()));

            assertEquals("live:rpc", helloService.hello("rpc"));
        }
    }

    private static void awaitBoth(HelloService helloService) {
        Set<String> answers = new HashSet<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (answers.size() < 2 && System.nanoTime() < deadline) {
            answers.add(helloService.hello("rpc"));
        }
    }

    private static HelloService discoveryStub(List<InetSocketAddress> addresses) {
        return (HelloService) stub(new DiscoveryAddressResolver(new FixedDiscovery(SERVICE_NAME, addresses), SERVICE_NAME)).createProxy();
    }

    private static RpcStub stub(AddressResolver resolver) {
        return new RpcStub(HelloService.class, new ClientChannel("test", resolver, RoundRobinLoadBalancer::new,
                new NettyClientTransport(), CircuitBreakerConfig.ofDefaults()));
    }

    private static int closedPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class FixedDiscovery implements ServiceDiscovery {
        private final String serviceName;
        private final List<InetSocketAddress> addresses;

        private FixedDiscovery(String serviceName, List<InetSocketAddress> addresses) {
            this.serviceName = serviceName;
            this.addresses = List.copyOf(addresses);
        }

        @Override
        public void subscribeService(String serviceName, Consumer<List<InetSocketAddress>> listener) {
            listener.accept(this.serviceName.equals(serviceName) ? addresses : List.of());
        }

        @Override
        public void shutdown() {
        }
    }

    private static final class EmbeddedServer implements AutoCloseable {
        private final EventLoopGroup bossGroup = new NioEventLoopGroup(1);
        private final EventLoopGroup workerGroup = new NioEventLoopGroup(1);
        private final EventLoopGroup handlerGroup = new DefaultEventLoopGroup(2);
        private final FrameHandler frameHandler;
        private final Channel channel;
        private final int port;

        private EmbeddedServer(HelloService service) throws InterruptedException {
            ServiceMap serviceMap = new ServiceMap();
            serviceMap.register(HelloService.class.getName(), service);
            ServiceRateLimiter rateLimiter = new ServiceRateLimiter();
            rateLimiter.register(HelloService.class.getName());
            this.frameHandler = new FrameHandler(serviceMap, 2);

            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.channel(NioServerSocketChannel.class);
            bootstrap.group(bossGroup, workerGroup);
            bootstrap.childHandler(new ChannelInitializer<NioSocketChannel>() {
                @Override
                protected void initChannel(NioSocketChannel ch) {
                    ch.attr(ClientCall.CALLS).setIfAbsent(new ConcurrentHashMap<>());
                    ChannelPipeline pipeline = ch.pipeline();
                    pipeline.addLast(new IdleStateHandler(15, 0, 0, TimeUnit.SECONDS));
                    pipeline.addLast(new LengthFieldBasedFrameDecoder(4 * 1024 * 1024, 11, 4, 0, 0));
                    pipeline.addLast(handlerGroup, new FastRPCSerializer());
                    pipeline.addLast(handlerGroup, new HeartBeatHandler());
                    pipeline.addLast(handlerGroup, new ProtocolValidator());
                    pipeline.addLast(handlerGroup, new RateLimiterHandler(rateLimiter));
                    pipeline.addLast(handlerGroup, new ProtocolExceptionHandler());
                    pipeline.addLast(handlerGroup, frameHandler);
                    pipeline.addLast(handlerGroup, new PacketHandler());
                }
            });
            this.channel = bootstrap.bind("127.0.0.1", 0).sync().channel();
            this.port = ((InetSocketAddress) channel.localAddress()).getPort();
        }

        private InetSocketAddress address() {
            return new InetSocketAddress("127.0.0.1", port);
        }

        @Override
        public void close() throws InterruptedException {
            channel.close().sync();
            frameHandler.close();
            bossGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
            workerGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
            handlerGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }
}
