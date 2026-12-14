package com.fastrpc.exception;

import com.fastrpc.circuitbreaker.CircuitBreaker;

public class CallNotPermittedException extends RuntimeException {

    private final transient String causingCircuitBreakerName;

    private CallNotPermittedException(CircuitBreaker circuitBreaker, String message) {
        super(message);
        this.causingCircuitBreakerName = circuitBreaker.getName();
    }

    public static CallNotPermittedException createCallNotPermittedException(
            CircuitBreaker circuitBreaker) {

        String message = String
                .format("CircuitBreaker '%s' is %s and does not permit further calls",
                        circuitBreaker.getName(), circuitBreaker.getState());

        return new CallNotPermittedException(circuitBreaker, message);
    }

    /**
     * Returns the name of the CircuitBreaker that caused this exception.
     */
    public String getCausingCircuitBreakerName() {
        return this.causingCircuitBreakerName;
    }
}
