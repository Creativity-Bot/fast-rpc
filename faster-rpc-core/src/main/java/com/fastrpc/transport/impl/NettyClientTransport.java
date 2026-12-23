package com.fastrpc.transport.impl;

import com.fastrpc.client.impl.NettyClient;
import com.fastrpc.codec.Codec;
import com.fastrpc.codec.impl.HessianCodec;
import com.fastrpc.constant.Flag;
import com.fastrpc.constant.MessageType;
import com.fastrpc.exception.SerializationException;
import com.fastrpc.exception.TimeoutException;
import com.fastrpc.exception.WriteFailureException;
import com.fastrpc.protocol.DataFrame;
import com.fastrpc.protocol.EncodedFrame;
import com.fastrpc.protocol.Frame;
import com.fastrpc.protocol.Packet;
import com.fastrpc.protocol.ResultFrame;
import com.fastrpc.proxy.InFlight;
import com.fastrpc.transport.Transport;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.util.concurrent.Promise;

import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public class NettyClientTransport implements Transport {

    private final Codec<Frame> codec = new HessianCodec<>();

    @Override
    public ChannelFuture connect(InetSocketAddress address) {
        return NettyClient.connect(address);
    }

    @Override
    public Object send(Channel channel, Frame requestFrame) throws Throwable {
        InFlight inFlight = channel.attr(InFlight.KEY).get();
        int nextRequestId = inFlight.nextId();

        Promise<ResultFrame> promise = channel.eventLoop().newPromise();
        inFlight.add(nextRequestId, promise);

        Packet packet = new Packet(requestFrame, nextRequestId, MessageType.REQUEST.getCode());

        channel.writeAndFlush(packet).addListener((ChannelFutureListener) writeFuture -> {
            if (!writeFuture.isSuccess()) {
                inFlight.remove(nextRequestId);
                promise.tryFailure(new WriteFailureException(writeFuture.cause()));
            }
        });

        if (!promise.await(3, TimeUnit.SECONDS)) {
            if (promise.tryFailure(new TimeoutException("rpc timeout"))) {
                // timeout trigger
                Packet cancelPacket = new Packet(null, nextRequestId, MessageType.REQUEST.getCode(), Flag.CANCEL);
                channel.writeAndFlush(cancelPacket);
                inFlight.remove(nextRequestId);
                throw new TimeoutException("rpc timeout");
            }

        }
        ResultFrame result = promise.sync().getNow();
        if (result.getException() != null) {
            throw result.getException();
        }
        return result.getResult();
    }

    @Override
    public Frame encode(Class<?> target, Method method, Object[] args) {
        try {
            return new EncodedFrame(codec.encode(new DataFrame(target, method.getName(), method.getParameterTypes(), args)));
        } catch (Exception e) {
            throw new SerializationException("failed to encode the request for "
                    + target.getName() + "." + method.getName(), e);
        }
    }
}
