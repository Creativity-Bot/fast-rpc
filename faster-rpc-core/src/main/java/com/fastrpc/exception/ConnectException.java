package com.fastrpc.exception;

public class ConnectException extends RuntimeException{

    public ConnectException(Throwable cause) {
        super(cause);
    }

    public ConnectException(String message) {
        super(message);
    }
}
