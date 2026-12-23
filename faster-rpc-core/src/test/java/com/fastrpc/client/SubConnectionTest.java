package com.fastrpc.client;

import com.fastrpc.circuitbreaker.CircuitBreakerStateMachine;
import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import io.netty.channel.Channel;
import io.netty.channel.ChannelPromise;
import io.netty.util.concurrent.GlobalEventExecutor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SubConnectionTest {
    private static final InetSocketAddress ADDRESS = new InetSocketAddress("127.0.0.1", 1);

    private final FakeTransport transport = new FakeTransport();
    private final SyncContext sync = new SyncContext();
    private final BlockingQueue<ConnectionState> states = new LinkedBlockingQueue<>();
    private final SubConnection connection = new SubConnection(ADDRESS,
            new CircuitBreakerStateMachine("test", CircuitBreakerConfig.ofDefaults()),
            () -> transport.connect(ADDRESS), GlobalEventExecutor.INSTANCE, sync, this::recordState);

    private void recordState() {
        states.add(connection.getState());
    }

    @Test
    void onlyOneAttemptRunsAtATime() throws Exception {
        assertEquals(ConnectionState.IDLE, connection.getState());
        for (int i = 0; i < 5; i++) {
            sync.execute(connection::requestConnection);
        }
        expect(ConnectionState.CONNECTING);
        ChannelPromise attempt = transport.nextAttempt(ADDRESS);
        assertNull(connection.getChannel());
        attempt.setSuccess();

        expect(ConnectionState.READY);
        assertSame(attempt.channel(), connection.getChannel());
        assertTrue(transport.attemptsTo(ADDRESS).isEmpty());
    }

    @Test
    void failureBacksOffLongerEachTimeAndEndsInIdle() throws Exception {
        IOException refused = new IOException("refused");
        long first = failOnce(refused);
        assertSame(refused, connection.getLastFailure());
        long second = failOnce(refused);
        // 160 to 200 ms, then 320 to 400 ms; timers may be late but not early
        assertTrue(first >= 155, "first backoff " + first);
        assertTrue(second >= 315, "second backoff " + second);
        // nothing is dialed without being asked
        assertTrue(transport.attemptsTo(ADDRESS).isEmpty());
    }

    @Test
    void connectionClosedAtOnceBacksOff() throws Exception {
        connectNow().close();
        expect(ConnectionState.TRANSIENT_FAILURE);
        assertInstanceOf(ClosedChannelException.class, connection.getLastFailure());
        assertNull(connection.getChannel());
        expect(ConnectionState.IDLE);
    }

    @Test
    void stableConnectionReturnsToIdleWhenClosed() throws Exception {
        Channel channel = connectNow();
        Thread.sleep(SubConnection.MIN_STABLE_MILLIS + 50);
        channel.close();
        expect(ConnectionState.IDLE);
    }

    @Test
    void shutdownLetsTheChannelDrain() throws Exception {
        Channel channel = connectNow();
        sync.execute(connection::shutdown);
        expect(ConnectionState.SHUTDOWN);
        assertNull(connection.getChannel());
        assertTrue(channel.isOpen());
    }

    @Test
    void channelOfAnAttemptThatOutlivesTheConnectionIsClosed() throws Exception {
        sync.execute(connection::requestConnection);
        expect(ConnectionState.CONNECTING);
        sync.execute(connection::closeNow);
        expect(ConnectionState.SHUTDOWN);

        ChannelPromise attempt = transport.nextAttempt(ADDRESS);
        attempt.setSuccess();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (attempt.channel().isOpen() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(!attempt.channel().isOpen());
        assertEquals(ConnectionState.SHUTDOWN, connection.getState());
    }

    /** Returns the length of the backoff period in milliseconds. */
    private long failOnce(Throwable cause) throws InterruptedException {
        sync.execute(connection::requestConnection);
        expect(ConnectionState.CONNECTING);
        transport.nextAttempt(ADDRESS).setFailure(cause);
        expect(ConnectionState.TRANSIENT_FAILURE);
        long begin = System.nanoTime();
        expect(ConnectionState.IDLE);
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
    }

    private Channel connectNow() throws InterruptedException {
        sync.execute(connection::requestConnection);
        expect(ConnectionState.CONNECTING);
        transport.nextAttempt(ADDRESS).setSuccess();
        expect(ConnectionState.READY);
        return connection.getChannel();
    }

    private void expect(ConnectionState expected) throws InterruptedException {
        ConnectionState next = states.poll(5, TimeUnit.SECONDS);
        assertNotNull(next, "still " + connection.getState() + ", expected " + expected);
        assertEquals(expected, next);
    }
}
