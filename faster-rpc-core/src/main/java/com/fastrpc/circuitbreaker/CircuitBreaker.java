package com.fastrpc.circuitbreaker;

import com.fastrpc.circuitbreaker.constant.StateTransition;


public interface CircuitBreaker {

    boolean tryAcquirePermission();
    void acquirePermission();
    void releasePermission();
    void onSuccess();
    void onError(Throwable t);
    String getName();
    StateTransition.State getState();

    interface CircuitBreakerState {

        boolean tryAcquirePermission();

        void acquirePermission();

        void releasePermission();

        void onError(Throwable throwable);

        void onSuccess();

        int attempts();

        StateTransition.State getState();

        CircuitBreakerMetrics getMetrics();
    }

    interface Metrics {

        float getFailureRate();

        int getNumberOfFailedCalls();
    }
}
