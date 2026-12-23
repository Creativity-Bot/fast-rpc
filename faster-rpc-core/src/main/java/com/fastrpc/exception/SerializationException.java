package com.fastrpc.exception;

/**
 * The request could not be encoded. Nothing was sent, and another attempt would fail the same way.
 */
public class SerializationException extends RuntimeException {
    public SerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
