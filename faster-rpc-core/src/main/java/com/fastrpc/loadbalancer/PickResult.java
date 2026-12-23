package com.fastrpc.loadbalancer;

import com.fastrpc.client.SubConnection;
import io.netty.channel.Channel;

/**
 * @param connection the chosen connection, only for {@link Kind#PICKED}
 * @param channel    its open channel, only for {@link Kind#PICKED}
 * @param cause      only for {@link Kind#UNAVAILABLE} and {@link Kind#REJECTED}
 */
public record PickResult(Kind kind, SubConnection connection, Channel channel, Throwable cause) {

    public enum Kind {
        /** A connection was chosen, and a permission of its circuit breaker is held. */
        PICKED,
        /** Nothing is ready yet. Wait for the next picker. */
        WAIT,
        /** No address can be reached. */
        UNAVAILABLE,
        /** The call must fail without a retry, for example because every circuit breaker is open. */
        REJECTED,
        /** Every ready connection was excluded, or excluded and rejected by its circuit breaker. */
        EXHAUSTED
    }

    private static final PickResult WAIT = new PickResult(Kind.WAIT, null, null, null);
    private static final PickResult EXHAUSTED = new PickResult(Kind.EXHAUSTED, null, null, null);

    /**
     * The caller must already hold a permission of the connection's circuit breaker.
     */
    public static PickResult picked(SubConnection connection, Channel channel) {
        return new PickResult(Kind.PICKED, connection, channel, null);
    }

    public static PickResult waitForNextPicker() {
        return WAIT;
    }

    public static PickResult unavailable(Throwable cause) {
        return new PickResult(Kind.UNAVAILABLE, null, null, cause);
    }

    public static PickResult rejected(RuntimeException cause) {
        return new PickResult(Kind.REJECTED, null, null, cause);
    }

    public static PickResult exhausted() {
        return EXHAUSTED;
    }

    /**
     * Gives the permission back when the picked connection will not be used after all.
     */
    public void release() {
        if (kind == Kind.PICKED) {
            connection.getCircuitBreaker().releasePermission();
        }
    }
}
