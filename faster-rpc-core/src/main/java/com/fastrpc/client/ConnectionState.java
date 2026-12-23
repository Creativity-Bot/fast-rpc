package com.fastrpc.client;

public enum ConnectionState {
    /** Not connected, and no attempt is planned until the load balancer asks for one. */
    IDLE,
    /** One attempt is in progress. */
    CONNECTING,
    /** Connected. */
    READY,
    /** The last attempt failed, or the connection was closed at once. No new attempt until the backoff period ends. */
    TRANSIENT_FAILURE,
    /** The address is no longer used. */
    SHUTDOWN
}
