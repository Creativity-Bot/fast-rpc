package com.fastrpc.proxy;

import com.fastrpc.client.ClientChannel;
import com.fastrpc.exception.ConnectException;
import com.fastrpc.exception.TimeoutException;
import com.fastrpc.exception.WriteFailureException;
import com.fastrpc.loadbalancer.PickResult;
import com.fastrpc.protocol.Frame;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Turns calls on an interface into RPCs over a {@link ClientChannel}, and retries them.
 */
public class RpcStub implements InvocationHandler {
    private static final int MAX_ATTEMPTS = 3;
    private static final int BACKOFF_PERIOD = 1;
    private static final int BACKOFF_MULTIPLIER = 2;

    private final Class<?> target;
    private final ClientChannel channel;

    public RpcStub(Class<?> target, ClientChannel channel) {
        this.target = target;
        this.channel = channel;
    }

    public Object createProxy() {
        return Proxy.newProxyInstance(target.getClassLoader(), new Class[]{target}, this);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "equals" -> proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                case "toString" -> target.getName() + " proxy";
                default -> throw new UnsupportedOperationException(method.getName());
            };
        }

        // encoded once, before a connection is chosen
        Frame request = channel.getTransport().encode(target, method, args);

        long backoffSeconds = BACKOFF_PERIOD;

        // nodes that failed since the last backoff
        Set<InetSocketAddress> failed = new HashSet<>();

        for (int attempt = 1; ;) {
            PickResult picked;
            try {
                picked = channel.pick(failed);
            } catch (ConnectException e) {
                // no node can be reached
                if (attempt++ >= MAX_ATTEMPTS) {
                    throw e;
                }
                picked = null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            }

            if (picked == null) {
                // no node is left to switch to: back off, then try all of them again
                backOff(backoffSeconds);
                backoffSeconds *= BACKOFF_MULTIPLIER;
                failed.clear();
                continue;
            }

            try {
                return channel.send(picked, request);
            } catch (WriteFailureException | TimeoutException | ClosedChannelException e) {
                if (attempt++ >= MAX_ATTEMPTS) {
                    throw e;
                }
                // go straight to a node that has not failed yet
                failed.add(picked.connection().getAddress());
            }
        }
    }

    private static void backOff(long seconds) throws InterruptedException {
        try {
            TimeUnit.SECONDS.sleep(seconds);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        }
    }
}
