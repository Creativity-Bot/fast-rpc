package com.fastrpc.transport;

import com.fastrpc.exception.SerializationException;
import com.fastrpc.protocol.Frame;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;

import java.lang.reflect.Method;
import java.net.InetSocketAddress;

public interface Transport {

    /**
     * Encodes a request on the calling thread.
     *
     * @throws SerializationException if an argument cannot be serialized
     */
    Frame encode(Class<?> target, Method method, Object[] args);

    /**
     * Starts connecting and returns without waiting.
     */
    ChannelFuture connect(InetSocketAddress address);

    /**
     * Sends an encoded request, waits for the response, and returns or throws what the provider did.
     */
    Object send(Channel channel, Frame request) throws Throwable;
}
