package com.fastrpc.proxy;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.config.ServiceMap;
import com.fastrpc.config.ServiceRateLimiter;
import com.fastrpc.constant.ClientCall;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.exception.CallNotPermittedException;
import com.fastrpc.exception.ConnectException;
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
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CoreRpcEndToEndTest {

    private static final String SERVICE_NAME = "order-service";

    @Test
    void directStubCompletesTheRpc() throws Exception {
        try (EmbeddedServer server = new EmbeddedServer(name -> "direct:" + name)) {
            HelloService helloService = (HelloService) new DirectStub(
                    HelloService.class,
                    "127.0.0.1",
                    server.port,
                    new NettyClientTransport(),
                    CircuitBreakerConfig.ofDefaults()).createProxy();

            assertEquals("direct:faster-rpc", helloService.hello("faster-rpc"));
        }
    }

    @Test
    void discoveryStubRoundRobinsAcrossServers() throws Exception {
        try (EmbeddedServer first = new EmbeddedServer(name -> "first:" + name);
             EmbeddedServer second = new EmbeddedServer(name -> "second:" + name)) {
            HelloService helloService = discoveryStub(List.of(first.address(), second.address()), CircuitBreakerConfig.ofDefaults());

            assertEquals("first:rpc", helloService.hello("rpc"));
            assertEquals("second:rpc", helloService.hello("rpc"));
            assertEquals("first:rpc", helloService.hello("rpc"));
        }
    }

    @Test
    void discoveryStubSkipsADeadAddress() throws Exception {
        try (EmbeddedServer live = new EmbeddedServer(name -> "live:" + name)) {
            HelloService helloService = discoveryStub(
                    List.of(new InetSocketAddress("127.0.0.1", closedPort()), live.address()),
                    CircuitBreakerConfig.ofDefaults());

            assertEquals("live:rpc", helloService.hello("rpc"));
        }
    }

    @Test
    void directStubOpensTheCircuitAfterConnectFailures() throws Exception {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .minimumNumberOfCalls(3)
                .failureRateThreshold(50)
                .slidingWindowSize(10)
                .waitDurationInOpenState(60)
                .build();
        HelloService helloService = (HelloService) new DirectStub(
                HelloService.class,
                "127.0.0.1",
                closedPort(),
                new NettyClientTransport(),
                config).createProxy();

        assertThrows(ConnectException.class, () -> helloService.hello("down"));
        assertThrows(CallNotPermittedException.class, () -> helloService.hello("down"));
    }

    private static HelloService discoveryStub(List<InetSocketAddress> addresses, CircuitBreakerConfig config) {
        return (HelloService) new DiscoverStub(
                HelloService.class,
                SERVICE_NAME,
                new RoundRobinLoadBalancer(),
                new FixedDiscovery(SERVICE_NAME, addresses),
                new NettyClientTransport(),
                config).createProxy();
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
        public void subscribeService(String serviceName) {
        }

        @Override
        public List<InetSocketAddress> getAddresses(String serviceName) {
            if (!this.serviceName.equals(serviceName)) {
                return List.of();
            }
            return addresses;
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
