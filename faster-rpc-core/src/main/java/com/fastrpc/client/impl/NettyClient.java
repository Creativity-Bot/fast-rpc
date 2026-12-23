package com.fastrpc.client.impl;

import com.fastrpc.exception.ConnectException;
import com.fastrpc.proxy.InFlight;
import com.fastrpc.serializer.FastRPCSerializer;
import com.fastrpc.service.handler.ClientHeartBeatHandler;
import com.fastrpc.service.handler.ResultHandler;
import com.fastrpc.validation.ProtocolValidator;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.logging.LoggingHandler;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.EventExecutorGroup;

import java.net.InetSocketAddress;

/**
 * Opens channels. All of them share one set of event loops.
 */
public final class NettyClient {

    private static final int CONNECT_TIMEOUT_MILLIS = 100;

    // shared by every connection; daemon threads, so they never keep the JVM alive
    private static final EventLoopGroup CLIENT_WORKER = new NioEventLoopGroup(0, new DefaultThreadFactory("frpc-client-io", true));

    private static final EventLoopGroup GROUP_HANDLER = new DefaultEventLoopGroup(0, new DefaultThreadFactory("frpc-client-handler", true));

    private NettyClient() {
    }

    /**
     * Runs short, non-blocking tasks after a delay.
     */
    public static EventExecutorGroup timer() {
        return CLIENT_WORKER;
    }

    /**
     * Starts connecting and returns without waiting.
     */
    public static ChannelFuture connect(InetSocketAddress address) {
        if (address.isUnresolved()) {
            // Netty would look it up on the event loop, which blocks the other connections
            throw new ConnectException("cannot resolve host " + address.getHostString());
        }
        Bootstrap bootstrap = new Bootstrap();
        bootstrap.channel(NioSocketChannel.class);
        bootstrap.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MILLIS);
        bootstrap.group(CLIENT_WORKER);
        bootstrap.handler(new ChannelInitializer<NioSocketChannel>() {
            @Override
            protected void initChannel(NioSocketChannel ch) {
                // set before any call, because the heartbeat of an unused connection needs it too
                ch.attr(InFlight.KEY).set(new InFlight());
                ChannelPipeline pipeline = ch.pipeline();
                pipeline.addLast(new IdleStateHandler(15, 10, 0));
                pipeline.addLast(new LengthFieldBasedFrameDecoder(4*1024*1024, 11, 4, 0, 0));
                pipeline.addLast(new LoggingHandler());
                pipeline.addLast(GROUP_HANDLER, new FastRPCSerializer());
                pipeline.addLast(GROUP_HANDLER, new ClientHeartBeatHandler());
                pipeline.addLast(GROUP_HANDLER, new ProtocolValidator());
                pipeline.addLast(GROUP_HANDLER, new ResultHandler());
            }
        });
        return bootstrap.connect(address);
    }
}
