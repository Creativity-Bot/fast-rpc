package com.fastrpc.client;

import com.fastrpc.protocol.Frame;
import com.fastrpc.transport.Transport;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.concurrent.GlobalEventExecutor;

import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Connection attempts finish only when the test says so. */
public class FakeTransport implements Transport {
    private final Map<InetSocketAddress, BlockingQueue<ChannelPromise>> attempts = new ConcurrentHashMap<>();

    @Override
    public ChannelFuture connect(InetSocketAddress address) {
        ChannelPromise attempt = new DefaultChannelPromise(new EmbeddedChannel(), GlobalEventExecutor.INSTANCE);
        attemptsTo(address).add(attempt);
        return attempt;
    }

    @Override
    public Frame encode(Class<?> target, Method method, Object[] args) {
        return null;
    }

    @Override
    public Object send(Channel channel, Frame request) throws Throwable {
        return channel;
    }

    BlockingQueue<ChannelPromise> attemptsTo(InetSocketAddress address) {
        return attempts.computeIfAbsent(address, key -> new LinkedBlockingQueue<>());
    }

    /** Waits for the next attempt to the address. */
    public ChannelPromise nextAttempt(InetSocketAddress address) throws InterruptedException {
        ChannelPromise attempt = attemptsTo(address).poll(5, TimeUnit.SECONDS);
        assertNotNull(attempt, "no connection attempt to " + address);
        return attempt;
    }
}
