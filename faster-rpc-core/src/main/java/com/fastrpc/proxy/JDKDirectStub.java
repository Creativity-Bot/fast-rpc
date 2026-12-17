package com.fastrpc.proxy;

import com.fastrpc.circuitbreaker.CircuitBreaker;
import com.fastrpc.circuitbreaker.CircuitBreakerStateMachine;
import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.exception.CallNotPermittedException;
import com.fastrpc.exception.ConnectException;
import com.fastrpc.exception.TimeoutException;
import com.fastrpc.exception.WriteFailureException;
import com.fastrpc.functions.CheckedSupplier;
import com.fastrpc.transport.Transport;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public class JDKDirectStub implements InvocationHandler {
    private static final int MAX_ATTEMPTS = 3;
    private static final int BACKOFF_PERIOD = 1;
    private static final int BACKOFF_MULTIPLIER = 2;

    private Class<?> target;
    private String hostName;
    private int port;
    private Transport transport;
    private CircuitBreakerConfig circuitBreakerConfig;
    private CircuitBreakerStateMachine circuitBreaker;


    public JDKDirectStub(Class<?> target, String hostName, int port, Transport transport, CircuitBreakerConfig circuitBreakerConfig) {
        this.target = target;
        this.hostName = hostName;
        this.port = port;
        this.transport = transport;
        this.circuitBreakerConfig = circuitBreakerConfig != null ? circuitBreakerConfig : CircuitBreakerConfig.ofDefaults();
        this.circuitBreaker = new CircuitBreakerStateMachine(hostName, this.circuitBreakerConfig);
    }

    public Object createProxy() {
        return Proxy.newProxyInstance(target.getClassLoader(), new Class[]{target}, this);
    }


    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        long backoffSeconds = BACKOFF_PERIOD;

        InetSocketAddress address = new InetSocketAddress(hostName, port);

        CheckedSupplier checkedSupplier = CircuitBreaker.decorateCheckedRunnable(circuitBreaker, () -> {
            return transport.send(address, target, method, args);
        });

        for (int attempt = 1; ;) {
            try {
                return checkedSupplier.get();
            } catch (ConnectException | WriteFailureException | TimeoutException | CallNotPermittedException e) {
                if (attempt++ >= MAX_ATTEMPTS) {
                    throw e;
                }
                try {
                    TimeUnit.SECONDS.sleep(backoffSeconds);
                    backoffSeconds *= BACKOFF_MULTIPLIER;
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    throw interruptedException;
                }
            } catch (Exception e) {
                throw e;
            }
        }
    }
}
