package com.fastrpc.client;

import com.fastrpc.circuitbreaker.CircuitBreaker;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.util.concurrent.EventExecutorGroup;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Manages the connection to one address. It outlives the channels: a reconnect replaces the channel, not this object.
 *
 * <pre>
 * IDLE --requestConnection()--> CONNECTING --success--> READY --closed--> IDLE
 *   ^                               |                     |
 *   |                        failure|                     |closed right after connecting
 *   |                               v                     |
 *   +------backoff ended---- TRANSIENT_FAILURE <----------+
 * </pre>
 *
 * The getters may be called by any thread. Everything else runs in the channel's {@link SyncContext}, so at most one
 * attempt is ever in progress.
 */
@Slf4j
public final class SubConnection {
    static final long INITIAL_BACKOFF_MILLIS = 200;
    // A stub makes its attempts over 3 seconds, so a call to a server that is back spans at least one reconnect.
    static final long MAX_BACKOFF_MILLIS = 3000;
    // Without this, a peer that accepts and closes at once would be dialed in a tight loop.
    static final long MIN_STABLE_MILLIS = 1000;
    // Longer than a call may take, so that the calls in flight on a removed address can finish.
    static final long DRAIN_MILLIS = 5000;

    private final InetSocketAddress address;
    private final CircuitBreaker circuitBreaker;
    private final Supplier<ChannelFuture> connector;
    private final EventExecutorGroup timer;
    private final SyncContext sync;
    private final Runnable onStateChange;

    // written only in sync, read by any thread
    private volatile ConnectionState state = ConnectionState.IDLE;
    private volatile Channel channel;
    private volatile Throwable lastFailure;

    // used only in sync
    private long backoffMillis = INITIAL_BACKOFF_MILLIS;
    private long connectedAtNanos;

    /**
     * @param connector     starts one connection attempt and returns without waiting for it
     * @param timer         runs the end of the backoff period
     * @param onStateChange runs in sync after each state change
     */
    public SubConnection(InetSocketAddress address, CircuitBreaker circuitBreaker, Supplier<ChannelFuture> connector,
                         EventExecutorGroup timer, SyncContext sync, Runnable onStateChange) {
        this.address = address;
        this.circuitBreaker = circuitBreaker;
        this.connector = connector;
        this.timer = timer;
        this.sync = sync;
        this.onStateChange = onStateChange;
    }

    public InetSocketAddress getAddress() {
        return address;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public ConnectionState getState() {
        return state;
    }

    /**
     * Returns the channel while READY, otherwise null. It may already be closed.
     */
    public Channel getChannel() {
        return channel;
    }

    public Throwable getLastFailure() {
        return lastFailure;
    }

    // ---- everything below runs in sync ----

    /**
     * Starts an attempt if the connection is idle, and does nothing otherwise.
     */
    public void requestConnection() {
        if (state != ConnectionState.IDLE) {
            return;
        }
        moveTo(ConnectionState.CONNECTING);
        ChannelFuture attempt;
        try {
            attempt = connector.get();
        } catch (Throwable t) {
            backOff(t);
            return;
        }
        attempt.addListener((ChannelFutureListener) done -> sync.execute(() -> onAttemptDone(done)));
    }

    /**
     * Stops using the address. The channel stays open for a while, so that the calls in flight can finish.
     */
    public void shutdown() {
        Channel current = stop();
        if (current != null) {
            timer.schedule(() -> current.close(), DRAIN_MILLIS, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Stops using the address and closes the channel at once.
     */
    public void closeNow() {
        Channel current = stop();
        if (current != null) {
            current.close();
        }
    }

    private Channel stop() {
        Channel current = channel;
        channel = null;
        moveTo(ConnectionState.SHUTDOWN);
        return current;
    }

    private void onAttemptDone(ChannelFuture attempt) {
        if (state != ConnectionState.CONNECTING) {
            // shut down during the attempt
            attempt.channel().close();
            return;
        }
        if (!attempt.isSuccess()) {
            backOff(attempt.cause());
            return;
        }
        Channel connected = attempt.channel();
        channel = connected;
        connectedAtNanos = System.nanoTime();
        moveTo(ConnectionState.READY);
        connected.closeFuture().addListener(closed -> sync.execute(() -> onClosed(connected)));
    }

    private void onClosed(Channel closed) {
        if (channel != closed) {
            // shut down in the meantime
            return;
        }
        channel = null;
        if (System.nanoTime() - connectedAtNanos < TimeUnit.MILLISECONDS.toNanos(MIN_STABLE_MILLIS)) {
            backOff(new ClosedChannelException());
        } else {
            backoffMillis = INITIAL_BACKOFF_MILLIS;
            moveTo(ConnectionState.IDLE);
        }
    }

    private void backOff(Throwable cause) {
        lastFailure = cause;
        // up to 20% shorter, so that clients do not all reconnect at the same moment
        long delay = backoffMillis - ThreadLocalRandom.current().nextLong(backoffMillis / 5);
        if (backoffMillis == INITIAL_BACKOFF_MILLIS) {
            log.warn("cannot connect to {}, retrying in the background: {}", address, String.valueOf(cause));
        } else {
            log.debug("cannot connect to {}, next attempt in {} ms: {}", address, delay, String.valueOf(cause));
        }
        backoffMillis = Math.min(backoffMillis * 2, MAX_BACKOFF_MILLIS);
        moveTo(ConnectionState.TRANSIENT_FAILURE);
        timer.schedule(() -> sync.execute(() -> {
            if (state == ConnectionState.TRANSIENT_FAILURE) {
                moveTo(ConnectionState.IDLE);
            }
        }), delay, TimeUnit.MILLISECONDS);
    }

    private void moveTo(ConnectionState next) {
        log.debug("connection to {}: {} -> {}", address, state, next);
        state = next;
        // queued, not called directly, so that the listener never runs in the middle of a transition
        sync.execute(onStateChange);
    }
}
